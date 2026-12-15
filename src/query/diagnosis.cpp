#include "query/diagnosis.h"

#include <google/protobuf/json/json.h>
#include <nlohmann/json.hpp>

#include <algorithm>
#include <charconv>
#include <cstdint>
#include <optional>
#include <ranges>
#include <string_view>

#include "causality/engine.h"
#include "core/causality/facts.h"
#include "platform/digest.h"
#include "platform/hex.h"
#include "platform/http.h"
#include "platform/time.h"

namespace etrace::query {
namespace {

using namespace causality;
using Json = nlohmann::json;

struct ClientError {
	int status;
	const char* message;
};

bool token(std::string_view value) {
	return !value.empty() && value.size() <= 128 && std::ranges::all_of(value, [](unsigned char c) {
		return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '.' ||
		       c == '-' || c == '_';
	});
}

template <class Number>
Number number(const httplib::Request& request, const char* name, Number fallback) {
	if (!request.has_param(name)) {
		return fallback;
	}
	auto text = request.get_param_value(name);
	Number out{};
	auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), out);
	if (error != std::errc() || end != text.data() + text.size()) {
		throw ClientError{400, "invalid numeric parameter"};
	}
	return out;
}

std::string encode(const google::protobuf::Message& message) {
	std::string result;
	google::protobuf::json::PrintOptions options;
	options.preserve_proto_field_names = true;
	options.always_print_fields_with_no_presence = true;
	if (!google::protobuf::json::MessageToJsonString(message, &result, options).ok()) {
		throw Error("failed to encode diagnosis");
	}
	return result;
}

}  // namespace

DiagnosisRoutes::DiagnosisRoutes(causality::Repository& repo, std::string tenant, log::Logger log,
                                 std::vector<Calibration> calibrations)
    : repo_(repo), tenant_(std::move(tenant)), log_(std::move(log)), calibrations_(std::move(calibrations)) {}

void DiagnosisRoutes::routes(httplib::Server& server) {
	auto guarded = [this](auto run) {
		return [this, run](const httplib::Request& req, httplib::Response& res) {
			try {
				run(req, res);
			} catch (const ClientError& error) {
				http::write_json(res, error.status, Json{{"error", error.message}}.dump());
			} catch (const causality::RequestConflict& e) {
				http::write_json(res, 409, Json{{"error", e.what()}}.dump());
			} catch (const std::exception& e) {
				log_.warn("diagnosis request failed", {{"err", e}});
				http::write_json(res, 503, R"({"error":"diagnosis storage unavailable"})");
			}
		};
	};
	auto read = [this](const httplib::Request& req, std::optional<uint64_t> revision = {}) {
		if (!revision && req.has_param("revision")) {
			revision = number<uint64_t>(req, "revision", 0);
			if (!*revision)
				throw ClientError{400, "invalid revision"};
		}
		auto report = repo_.diagnosis(tenant_, req.matches[1].str(), revision);
		if (!report) {
			throw ClientError{404, "diagnosis or revision not found"};
		}
		return *report;
	};
	server.Get("/api/v1/capabilities", guarded([this](const auto& req, auto& res) {
		           const auto node = req.get_param_value("node");
		           if (node.empty() || node.size() > 256) {
			           throw ClientError{400, "node is required"};
		           }
		           auto observations = repo_.capabilities(tenant_, node);
		           Json body{{"node", node},
		                     {"status", observations.empty() ? "UNKNOWN" : "OBSERVED"},
		                     {"observations", Json::array()}};
		           for (const auto& event : observations) {
			           body["observations"].push_back(
			                   {{"provider", event.provider()},
			                    {"event", Json::parse(encode(event.id()))},
			                    {"capabilities", Json::parse(encode(event.capabilities()))}});
		           }
		           http::write_json(res, 200, body.dump());
	           }));
	server.Get("/api/v1/targets", guarded([this](const auto& req, auto& res) {
		           const auto job_id = req.get_param_value("job_id");
		           auto trace = req.get_param_value("trace_id");
		           const auto end = number<int64_t>(req, "end_ns", unix_nano(now()));
		           const auto begin =
		                   number<int64_t>(req, "begin_ns", end > 60000000000LL ? end - 60000000000LL : 0);
		           if (!token(job_id) || begin <= 0 || end <= begin || end - begin > kMaxWindowNs ||
		               begin < unix_nano(now() - 24h) || end > unix_nano(now()) ||
		               (!trace.empty() && !is_lower_hex(trace, 32)))
			           throw ClientError{400, "invalid job, completed time window or trace"};
		           causality::Job job;
		           job.request.set_job_id(job_id);
		           job.request.set_begin_ns(begin);
		           job.request.set_end_ns(end);
		           job.revision = 1;
		           job.input_cutoff = unix_nano(now());
		           const causality::SolveBudget budget;
		           const auto input = repo_.load(tenant_, job, budget.max_events, budget.max_input_bytes);
		           Json result{{"begin_ns", std::to_string(begin)},
		                       {"end_ns", std::to_string(end)},
		                       {"truncated", input.truncated()},
		                       {"targets", Json::array()}};
		           std::vector<const v1::Event*> items;
		           for (const auto& event : input.events()) {
			           if (event.has_capabilities() || event.has_gap() || !valid(event))
				           continue;
			           if (!trace.empty() && trace != hex_encode(std::span(reinterpret_cast<const uint8_t*>(
			                                                                       event.trace_id().data()),
			                                                               event.trace_id().size())))
				           continue;
			           items.push_back(&event);
		           }
		           std::ranges::sort(items, [](const auto* a, const auto* b) {
			           if (a->stamp().normalized_ns() != b->stamp().normalized_ns())
				           return a->stamp().normalized_ns() > b->stamp().normalized_ns();
			           return key(a->id()) < key(b->id());
		           });
		           for (auto* e : items) {
			           if (result["targets"].size() >= 256) {
				           result["truncated"] = true;
				           break;
			           }
			           Json row{
			                   {"event", Json::parse(encode(e->id()))},
			                   {"host", e->host_id()},
			                   {"provider", e->provider()},
			                   {"time_ns", std::to_string(e->stamp().normalized_ns())},
			                   {"kind",
			                    std::string(
			                            e->GetDescriptor()->FindFieldByNumber(e->payload_case())->name())}};
			           if (e->has_wait())
				           row["relation"] = v1::Relation_Name(e->wait().completion_relation());
			           if (e->has_execution())
				           row["work"] = v1::WorkKind_Name(e->execution().kind());
			           if (e->has_collective()) {
				           row["group"] = e->collective().group_uuid();
				           row["collective_sequence"] = std::to_string(e->collective().sequence());
				           row["rank"] = e->collective().rank();
				           row["phase"] = v1::Phase_Name(e->collective().phase());
				           row["operation"] = e->collective().operation().name();
			           }
			           result["targets"].push_back(std::move(row));
		           }
		           http::write_json(res, 200, result.dump());
	           }));
	server.Post("/api/v1/diagnoses", guarded([this](const auto& req, auto& res) {
		            const auto key = req.get_header_value("Idempotency-Key");
		            if (!token(key) || req.body.size() > 8192) {
			            throw ClientError{400, "invalid idempotency key or request size"};
		            }
		            v1::DiagnosisRequest command;
		            if (!google::protobuf::json::JsonStringToMessage(req.body, &command).ok() ||
		                !token(command.job_id()) || !valid(command.target()) || command.begin_ns() <= 0 ||
		                command.end_ns() <= command.begin_ns() ||
		                command.end_ns() - command.begin_ns() > kMaxWindowNs ||
		                command.begin_ns() < unix_nano(now() - 24h) || command.end_ns() > unix_nano(now())) {
			            throw ClientError{400, "invalid job, completed window or target"};
		            }
		            const auto previous = sha256_hex(key + ":" + command.SerializeAsString());
		            const auto id = repo_.diagnosis(tenant_, previous, {}) ? previous
		                                                                   : sha256_hex("diagnosis:v2:" + key);
		            repo_.submit(tenant_, id, command);
		            res.set_header("Location", "/api/v1/diagnoses/" + id);
		            http::write_json(res, 202, Json{{"id", id}, {"status", "ACCEPTED"}}.dump());
	            }));
	server.Get(R"(/api/v1/diagnoses/([A-Za-z0-9_-]{1,128}))", guarded([read](const auto& req, auto& res) {
		           auto report = read(req);
		           report.clear_edges();
		           report.clear_nodes();
		           report.clear_collectives();
		           auto body = Json::parse(encode(report));
		           if (!report.has_peer_gpu_impact_ns()) {
			           body["peer_gpu_impact_ns"] = nullptr;
		           }
		           if (!report.has_critical_path_delay_ns()) {
			           body["critical_path_delay_ns"] = nullptr;
		           }
		           http::write_json(res, 200, body.dump());
	           }));
	server.Get(R"(/api/v1/diagnoses/([A-Za-z0-9_-]{1,128})/graph)", guarded([read](const auto& req, auto& res) {
		           auto revision = number<uint64_t>(req, "revision", 0);
		           auto offset = number<int>(req, "offset", 0);
		           auto limit = number<int>(req, "limit", 100);
		           if (offset < 0 || (offset > 0 && !revision) || limit <= 0 || limit > 500) {
			           throw ClientError{400, "invalid pagination or missing snapshot revision"};
		           }
		           auto report = read(req, revision ? std::optional(revision) : std::nullopt);
		           const auto type = req.get_param_value("type");
		           if (!type.empty() && type != "nodes" && type != "edges") {
			           throw ClientError{400, "invalid graph item type"};
		           }
		           const bool nodes = type == "nodes";
		           const int size = nodes ? report.nodes_size() : report.edges_size();
		           if (offset > size) {
			           throw ClientError{400, "graph offset exceeds snapshot size"};
		           }
		           const auto key = nodes ? "nodes" : "edges";
		           Json body{{"status", report.status()},
		                     {"graph_revision", std::to_string(report.graph_revision())},
		                     {"truncated", report.truncated()},
		                     {key, Json::array()},
		                     {"next_offset", nullptr}};
		           const int count = std::min(size - offset, limit);
		           for (int i = 0; i < count; ++i) {
			           if (nodes) {
				           body[key].push_back(Json::parse(encode(report.nodes(offset + i))));
			           } else {
				           body[key].push_back(Json::parse(encode(report.edges(offset + i))));
			           }
		           }
		           if (offset + count < size) {
			           body["next_offset"] = offset + count;
		           }
		           http::write_json(res, 200, body.dump());
	           }));
	server.Get(R"(/api/v1/diagnoses/([A-Za-z0-9_-]{1,128})/critical-path)",
	           guarded([read](const auto& req, auto& res) {
		           auto report = read(req);
		           report.clear_edges();
		           report.clear_nodes();
		           report.clear_collectives();
		           http::write_json(res, 200, encode(report));
	           }));
	server.Get(R"(/api/v1/diagnoses/([A-Za-z0-9_-]{1,128})/collectives)",
	           guarded([read](const auto& req, auto& res) {
		           auto report = read(req);
		           report.clear_edges();
		           report.clear_nodes();
		           report.clear_critical_path();
		           http::write_json(res, 200, encode(report));
	           }));
	server.Post(R"(/api/v1/diagnoses/([A-Za-z0-9_-]{1,128})/simulate)",
	            guarded([this, read](const auto& req, auto& res) {
		            v1::SimulationRequest scenario;
		            if (req.body.size() > 65536 ||
		                !google::protobuf::json::JsonStringToMessage(req.body, &scenario).ok() ||
		                scenario.graph_revision() == 0 || scenario.interventions().empty() ||
		                scenario.interventions_size() > 128) {
			            throw ClientError{400, "invalid simulation request"};
		            }
		            for (const auto& intervention : scenario.interventions()) {
			            if (!valid(intervention.event()) || intervention.reduction_ns() == 0) {
				            throw ClientError{400, "invalid intervention"};
			            }
		            }
		            const auto id = req.matches[1].str();
		            auto report = read(req, scenario.graph_revision());
		            if (report.graph_revision() != scenario.graph_revision()) {
			            throw ClientError{409, "a published graph revision is required"};
		            }
		            const causality::SolveBudget budget;
		            auto input = repo_.snapshot(tenant_, id, scenario.graph_revision(), budget.max_events,
		                                        budget.max_input_bytes);
		            if (!input) {
			            http::write_json(res, 200,
			                             Json{{"status", "model_unvalidated"},
			                                  {"graph_revision", std::to_string(report.graph_revision())},
			                                  {"benefit_ns", nullptr}}
			                                     .dump());
			            return;
		            }
		            const auto check = calibrated_model(*input, id, calibrations_);
		            std::vector<v1::Intervention> changes(scenario.interventions().begin(),
		                                                  scenario.interventions().end());
		            auto sim = causality::simulate(*input, changes, check, budget);
		            auto body = Json::parse(encode(sim));
		            if (!sim.has_benefit_ns()) {
			            body["benefit_ns"] = nullptr;
		            }
		            http::write_json(res, 200, body.dump());
	            }));
	server.Post(R"(/api/v1/diagnoses/([A-Za-z0-9_-]{1,128})/cancel)", guarded([this](const auto& req, auto& res) {
		            if (!repo_.cancel(tenant_, req.matches[1].str())) {
			            throw ClientError{404, "diagnosis not found"};
		            }
		            http::write_json(res, 200, R"({"status":"CANCELLED"})");
	            }));
}

}  // namespace etrace::query
