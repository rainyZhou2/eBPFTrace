#include "etrace_analyze.h"

#include <google/protobuf/json/json.h>
#include <atomic>
#include <charconv>
#include <cstring>
#include <memory>
#include <set>

#include "core/causality/facts.h"
#include "recorder/io.h"
#include "toolkit/analyze.h"
#include "wire/wire.h"

namespace {
using namespace etrace;
using report::Json;
struct Limits {
	uint64_t input = 4ULL << 30;
	uint64_t output = 8ULL << 20;
	uint32_t inflight = 2;
	std::atomic_uint active{};
};

struct Options {
	toolkit::Request request;
	std::chrono::milliseconds timeout{30000};
	std::string kind;
};

template <class Function>
int32_t protect(Function fn) noexcept {
	try {
		return fn();
	} catch (const toolkit::Unsupported&) {
		return ET_UNSUPPORTED;
	} catch (const toolkit::Cancelled&) {
		return ET_CANCELLED;
	} catch (const toolkit::Limit&) {
		return ET_LIMIT;
	} catch (const recorder::ArchiveLimit&) {
		return ET_LIMIT;
	} catch (const recorder::AccessDenied&) {
		return ET_DENIED;
	} catch (const std::bad_alloc&) {
		return ET_LIMIT;
	} catch (const recorder::InvalidArchive&) {
		return ET_INVALID;
	} catch (const toolkit::InvalidInput&) {
		return ET_INVALID;
	} catch (const wire::InvalidBatch&) {
		return ET_INVALID;
	} catch (const Json::exception&) {
		return ET_INVALID;
	} catch (const std::system_error& e) {
		return e.code() == std::errc::permission_denied ? ET_DENIED : ET_IO;
	} catch (const Error&) {
		return ET_IO;
	} catch (...) {
		return ET_INTERNAL;
	}
}

causality::v1::ImpactFilter parse_impact(Json input) {
	if (!input.is_object() || !input.at("resource").is_object())
		throw toolkit::InvalidInput("invalid impact filter");
	input.emplace("include_exposures", false);
	input.emplace("input_cutoff_ns", "0");
	input.at("resource").emplace("partial", false);
	causality::v1::ImpactFilter filter;
	// ProtoJSON accepts aliases, bare numbers and nulls. Require the v1 SDK's lossless wire representation.
	if (!google::protobuf::json::JsonStringToMessage(input.dump(), &filter).ok() ||
	    !causality::stable(filter.resource()) || filter.input_cutoff_ns() < 0 ||
	    Json::parse(toolkit::proto_json(filter)) != input)
		throw toolkit::InvalidInput("invalid impact filter");
	return filter;
}

Options parse(et_view data) {
	if (!data.data || !data.size || data.size > 65536)
		throw toolkit::InvalidInput("invalid options size");
	std::set<std::pair<int, std::string>> keys;
	auto j = Json::parse(data.data, data.data + data.size, [&](int depth, Json::parse_event_t event, Json& value) {
		if (depth > 4 ||
		    (event == Json::parse_event_t::key && !keys.emplace(depth, value.get<std::string>()).second))
			throw toolkit::InvalidInput("invalid option structure");
		return true;
	});
	if (!j.is_object() || j.at("schema") != "etrace.analyze/v1")
		throw toolkit::Unsupported("unsupported schema");
	for (auto& [name, value] : j.items()) {
		if (name != "mode" && name != "input_kind" && name != "timeout_ms" && name != "target" &&
		    name != "window" && name != "schema" && name != "format" && name != "impact")
			throw toolkit::InvalidInput("unknown option");
	}
	Options o;
	o.kind = j.at("input_kind").get<std::string>();
	o.request.derive = j.at("mode") == "derive";
	if ((!o.request.derive && j.at("mode") != "exact") || j.value("format", "json") != "json" ||
	    (o.kind != "archive" && o.kind != "window_pb" && o.kind != "impact_pb") ||
	    (o.request.derive && o.kind != "archive"))
		throw toolkit::Unsupported("unsupported analysis mode");
	if (j.contains("timeout_ms")) {
		auto& v = j.at("timeout_ms");
		if (!v.is_number_unsigned() || v == 0 || v > 300000)
			throw toolkit::InvalidInput("invalid deadline");
		o.timeout = std::chrono::milliseconds(v.get<unsigned>());
	}
	if (j.contains("window")) {
		auto& v = j.at("window");
		if (o.kind != "archive" || o.request.derive || !v.is_number_unsigned() || v >= 65536)
			throw toolkit::InvalidInput("invalid window");
		o.request.window = v.get<unsigned>();
	}
	if (j.contains("target")) {
		const auto& input = j.at("target");
		if (!o.request.derive || !input.is_object() || input.size() != 2)
			throw toolkit::InvalidInput("invalid target");
		const auto& source = input.at("source_instance").get_ref<const std::string&>();
		const auto& sequence = input.at("sequence").get_ref<const std::string&>();
		uint64_t number = 0;
		const char* end = sequence.data() + sequence.size();
		auto parsed = std::from_chars(sequence.data(), end, number);
		if (source.empty() || source.size() > 256 || source.find('\0') != source.npos || sequence.empty() ||
		    sequence.front() == '0' || parsed.ec != std::errc{} || parsed.ptr != end || !number)
			throw toolkit::InvalidInput("invalid target");
		auto& target = o.request.target.emplace();
		target.set_source_instance(source);
		target.set_sequence(number);
		if (!causality::valid(target))
			throw toolkit::InvalidInput("invalid target");
	}
	if (j.contains("impact")) {
		if (!o.request.derive || o.request.target)
			throw toolkit::InvalidInput("impact requires an exclusive derived query");
		o.request.impact = parse_impact(std::move(j.at("impact")));
	}
	return o;
}
}  // namespace

struct et_ctx {
	std::shared_ptr<Limits> limits = std::make_shared<Limits>();
};
struct et_request {
	std::shared_ptr<Limits> limits;
	Options options;
	std::atomic_flag used{};
	std::stop_source cancel;
};

namespace {
template <class Read>
int32_t execute(et_request* req, et_buffer* result, Read read) {
	if (!result)
		return ET_INVALID;
	*result = {};
	if (!req || req->used.test_and_set())
		return ET_INVALID;
	auto& limits = *req->limits;
	if (limits.active.fetch_add(1) >= limits.inflight) {
		--limits.active;
		return ET_BUSY;
	}
	struct Guard {
		Limits& limits;
		~Guard() { --limits.active; }
	} guard{limits};
	auto& options = req->options;
	auto& budget = options.request.budget;
	budget.stop = req->cancel.get_token();
	budget.deadline = std::chrono::steady_clock::now() + options.timeout;
	int code = protect([&] {
		toolkit::checkpoint(budget);
		auto json = read(options);
		auto bytes = toolkit::encode(json, budget);
		if (bytes.size() > limits.output)
			throw toolkit::Limit("result exceeds request limit");
		auto data = std::make_unique<uint8_t[]>(bytes.size());
		std::memcpy(data.get(), bytes.data(), bytes.size());
		toolkit::checkpoint(budget);
		*result = {data.release(), bytes.size()};
		return ET_OK;
	});
	if (code != ET_OK && budget.stop.stop_requested())
		return ET_CANCELLED;
	if (code != ET_OK && budget.interrupted())
		return ET_DEADLINE;
	return code;
}
}  // namespace

extern "C" {
uint32_t et_abi_version() {
	return ET_ANALYZE_ABI_V1;
}
int32_t et_ctx_create_v1(const et_config_v1* cfg, et_ctx** out) {
	if (!out)
		return ET_INVALID;
	*out = nullptr;
	return protect([&] {
		if (!cfg || cfg->struct_size < offsetof(et_config_v1, max_input_bytes))
			return ET_INVALID;
		if (cfg->abi_version != ET_ANALYZE_ABI_V1)
			return ET_UNSUPPORTED;
		auto ctx = std::make_unique<et_ctx>();
		auto& l = *ctx->limits;
		if (cfg->struct_size >= offsetof(et_config_v1, max_result_bytes) && cfg->max_input_bytes)
			l.input = cfg->max_input_bytes;
		if (cfg->struct_size >= offsetof(et_config_v1, max_inflight) && cfg->max_result_bytes)
			l.output = cfg->max_result_bytes;
		if (cfg->struct_size >= offsetof(et_config_v1, reserved) && cfg->max_inflight)
			l.inflight = cfg->max_inflight;
		if (cfg->struct_size >= sizeof(et_config_v1) && cfg->reserved)
			return ET_INVALID;
		if (l.input > (4ULL << 30) || l.output > (8ULL << 20) || l.inflight > 64)
			return ET_LIMIT;
		*out = ctx.release();
		return ET_OK;
	});
}
int32_t et_request_create_v1(et_ctx* ctx, et_view data, et_request** out) {
	if (!out)
		return ET_INVALID;
	*out = nullptr;
	if (!ctx)
		return ET_INVALID;
	return protect([&] {
		auto req = std::make_unique<et_request>();
		req->limits = ctx->limits;
		req->options = parse(data);
		*out = req.release();
		return ET_OK;
	});
}
int32_t et_analyze_fd_v1(et_request* req, int fd, et_buffer* out) {
	return execute(req, out, [&](const Options& o) {
		auto& b = o.request.budget;
		Json result;
		if (o.kind == "archive") {
			recorder::ArchiveReader reader(fd, [&] { toolkit::checkpoint(b); },
			                               {.archive_bytes = req->limits->input});
			result = toolkit::analyze(reader, o.request);
		} else {
			auto file = recorder::io::duplicate(fd);
			auto size = file.size();
			if (size > req->limits->input || size > b.max_input_bytes)
				throw toolkit::Limit("input too large");
			result = toolkit::analyze_window(file.read(0, size), o.kind == "impact_pb", b);
		}
		return result;
	});
}
int32_t et_analyze_bytes_v1(et_request* req, et_view data, et_buffer* out) {
	return execute(req, out, [&](const Options& o) {
		if (!data.data || !data.size)
			throw toolkit::InvalidInput("empty input");
		if (data.size > req->limits->input)
			throw toolkit::Limit("input too large");
		auto& b = o.request.budget;
		std::string_view bytes(reinterpret_cast<const char*>(data.data), data.size);
		if (o.kind != "archive")
			return toolkit::analyze_window(bytes, o.kind == "impact_pb", b);
		recorder::ArchiveReader reader(std::span<const char>(bytes), [&] { toolkit::checkpoint(b); });
		return toolkit::analyze(reader, o.request);
	});
}
void et_request_cancel_v1(et_request* req) {
	if (req)
		req->cancel.request_stop();
}
void et_request_release_v1(et_request* req) {
	delete req;
}
void et_buffer_free_v1(et_buffer* b) {
	if (b) {
		delete[] b->data;
		*b = {};
	}
}
void et_ctx_release_v1(et_ctx* ctx) {
	delete ctx;
}
}
