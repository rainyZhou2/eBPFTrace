#include "agent/exporter/otlp.h"

#include <httplib.h>

#include <algorithm>
#include <cctype>
#include <format>
#include <map>
#include <span>
#include <tuple>
#include <unordered_map>
#include <vector>

#include "opentelemetry/proto/common/v1/common.pb.h"
#include "opentelemetry/proto/profiles/v1development/profiles.pb.h"
#include "opentelemetry/proto/resource/v1/resource.pb.h"
#include "opentelemetry/proto/trace/v1/trace.pb.h"
#include "platform/digest.h"
#include "platform/hex.h"
#include "query/service.h"

namespace etrace::agent::otlp {

namespace {

namespace common_v1 = opentelemetry::proto::common::v1;
namespace resource_v1 = opentelemetry::proto::resource::v1;
namespace trace_v1 = opentelemetry::proto::trace::v1;
namespace profiles_v1 = opentelemetry::proto::profiles::v1development;
using opentelemetry::proto::collector::profiles::v1development::ExportProfilesServiceRequest;
using opentelemetry::proto::collector::profiles::v1development::ExportProfilesServiceResponse;
using opentelemetry::proto::collector::profiles::v1development::ProfilesService;
using opentelemetry::proto::collector::trace::v1::ExportTraceServiceRequest;
using opentelemetry::proto::collector::trace::v1::ExportTraceServiceResponse;
using opentelemetry::proto::collector::trace::v1::TraceService;

bool has_crlf(std::string_view s) {
	return s.find('\r') != std::string_view::npos || s.find('\n') != std::string_view::npos;
}

std::string lower_ascii(std::string_view s) {
	std::string out(s);
	for (auto& c : out) {
		c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
	}
	return out;
}

bool valid_header_name(std::string_view k) {
	if (k.empty() || has_crlf(k)) {
		return false;
	}
	for (unsigned char c : k) {
		if (!(std::isalnum(c) || c == '-' || c == '_' || c == '.')) {
			return false;
		}
	}
	return true;
}

struct PodContainerKey {
	std::string pod_uid;
	std::string ns;
	std::string pod;
	std::string container;
	std::string container_id;

	auto operator<=>(const PodContainerKey&) const = default;
};

PodContainerKey key_for_task(const model::Task& t) {
	return PodContainerKey{t.pod.uid, t.pod.ns, t.pod.name, t.pod.container, t.container_id};
}

void add_str_kv(google::protobuf::RepeatedPtrField<common_v1::KeyValue>* dst, std::string_view k, std::string_view v) {
	if (v.empty()) {
		return;
	}
	auto* kv = dst->Add();
	kv->set_key(std::string(k));
	kv->mutable_value()->set_string_value(std::string(v));
}

void add_int_kv(google::protobuf::RepeatedPtrField<common_v1::KeyValue>* dst, std::string_view k, int64_t v) {
	auto* kv = dst->Add();
	kv->set_key(std::string(k));
	kv->mutable_value()->set_int_value(v);
}

void populate_resource(resource_v1::Resource& out, const Options& opts, const model::Resource& res,
                       const PodContainerKey& pk) {
	auto* attrs = out.mutable_attributes();
	add_str_kv(attrs, "service.name", opts.service_name);
	add_str_kv(attrs, "host.name", res.node);
	add_str_kv(attrs, "service.instance.id", res.agent_id);
	add_str_kv(attrs, "telemetry.sdk.name", "etrace");
	add_str_kv(attrs, "telemetry.sdk.version", res.agent_version);
	add_str_kv(attrs, "k8s.pod.uid", pk.pod_uid);
	add_str_kv(attrs, "k8s.namespace.name", pk.ns);
	add_str_kv(attrs, "k8s.pod.name", pk.pod);
	add_str_kv(attrs, "k8s.container.name", pk.container);
	add_str_kv(attrs, "container.id", pk.container_id);
	for (const auto& [k, v] : res.labels) {
		add_str_kv(attrs, k, v);
	}
}

std::string derive_id_bytes(std::string_view seed, size_t n_bytes) {
	auto hex = sha256_hex(seed);
	std::string raw(n_bytes, '\0');
	hex_decode(std::string_view(hex).substr(0, n_bytes * 2),
	           std::span<uint8_t>(reinterpret_cast<uint8_t*>(raw.data()), n_bytes));
	bool all_zero = true;
	for (unsigned char c : raw) {
		if (c != 0) {
			all_zero = false;
			break;
		}
	}
	if (all_zero && !raw.empty()) {
		raw[0] = 1;
	}
	return raw;
}

class DictionaryBuilder {
public:
	explicit DictionaryBuilder(profiles_v1::ProfilesDictionary& dict) : dict_(dict) {
		// profiles.proto mandates element [0] in every dictionary table be the zero value.
		dict_.add_string_table("");
		dict_.add_mapping_table();
		dict_.add_location_table();
		dict_.add_function_table();
		auto* zero_link = dict_.add_link_table();
		zero_link->set_trace_id(std::string(16, '\0'));
		zero_link->set_span_id(std::string(8, '\0'));
		dict_.add_attribute_table();
		dict_.add_stack_table();
		strings_.emplace("", 0);
	}

	int32_t str(std::string_view s) {
		auto [it, inserted] = strings_.try_emplace(std::string(s), dict_.string_table_size());
		if (inserted) {
			dict_.add_string_table(std::string(s));
		}
		return it->second;
	}

	int32_t mapping(std::string_view module) {
		if (module.empty()) {
			return 0;
		}
		auto [it, inserted] = mappings_.try_emplace(std::string(module), dict_.mapping_table_size());
		if (inserted) {
			auto* m = dict_.add_mapping_table();
			m->set_filename_strindex(str(module));
		}
		return it->second;
	}

	int32_t function(std::string_view name, std::string_view module) {
		const auto fn = name.empty() ? std::string_view("[unknown]") : name;
		std::string key = std::string(module) + '\0' + std::string(fn);
		auto [it, inserted] = functions_.try_emplace(std::move(key), dict_.function_table_size());
		if (inserted) {
			auto* f = dict_.add_function_table();
			const auto idx = str(fn);
			f->set_name_strindex(idx);
			f->set_system_name_strindex(idx);
			if (!module.empty()) {
				f->set_filename_strindex(str(module));
			}
		}
		return it->second;
	}

	int32_t location(std::string_view symbol_or_fn, std::string_view module, uint64_t addr) {
		std::string key = std::format("{}\0{}\0{:x}", module, symbol_or_fn, addr);
		auto [it, inserted] = locations_.try_emplace(std::move(key), dict_.location_table_size());
		if (inserted) {
			const int32_t map_idx = mapping(module);
			const int32_t fn_idx = function(symbol_or_fn, module);
			auto* loc = dict_.add_location_table();
			loc->set_mapping_index(map_idx);
			loc->set_address(addr);
			loc->add_lines()->set_function_index(fn_idx);
		}
		return it->second;
	}

	int32_t stack(const model::Stack& frames, const std::vector<model::Hop>& chain) {
		std::vector<int32_t> locs;
		locs.reserve(frames.size() + chain.size() * 4);
		for (const auto& f : frames) {
			locs.push_back(location(f.function.empty() ? "[unknown]" : f.function, f.module, f.address));
		}
		for (const auto& h : chain) {
			if (!h.task.comm.empty()) {
				locs.push_back(location("<- " + h.task.comm, "[wakeup]", 0));
			}
			for (const auto& wf : h.wake_stack) {
				locs.push_back(location(wf.function.empty() ? "[unknown]" : wf.function, wf.module,
				                        wf.address));
			}
			for (const auto& wtf : h.wait_stack) {
				locs.push_back(location(wtf.function.empty() ? "[unknown]" : wtf.function, wtf.module,
				                        wtf.address));
			}
		}
		if (locs.empty()) {
			locs.push_back(location("[unknown]", "", 0));
		}
		std::string key(reinterpret_cast<const char*>(locs.data()), locs.size() * sizeof(int32_t));
		auto [it, inserted] = stacks_.try_emplace(std::move(key), dict_.stack_table_size());
		if (inserted) {
			auto* st = dict_.add_stack_table();
			for (int32_t idx : locs) {
				st->add_location_indices(idx);
			}
		}
		return it->second;
	}

	int32_t str_attr(std::string_view k, std::string_view v) {
		std::string key = std::format("s:{}\0{}", k, v);
		auto [it, inserted] = attrs_.try_emplace(std::move(key), dict_.attribute_table_size());
		if (inserted) {
			const int32_t k_idx = str(k);
			auto* kv = dict_.add_attribute_table();
			kv->set_key_strindex(k_idx);
			kv->mutable_value()->set_string_value(std::string(v));
		}
		return it->second;
	}

	int32_t int_attr(std::string_view k, int64_t v) {
		std::string key = std::format("i:{}\0{}", k, v);
		auto [it, inserted] = attrs_.try_emplace(std::move(key), dict_.attribute_table_size());
		if (inserted) {
			const int32_t k_idx = str(k);
			auto* kv = dict_.add_attribute_table();
			kv->set_key_strindex(k_idx);
			kv->mutable_value()->set_int_value(v);
		}
		return it->second;
	}

	int32_t link(const model::TraceContext& tc) {
		if (!tc.valid() || tc.span_id == std::array<uint8_t, 8>{}) {
			return 0;
		}
		std::string key(reinterpret_cast<const char*>(tc.trace_id.data()), 16);
		key.append(reinterpret_cast<const char*>(tc.span_id.data()), 8);
		auto [it, inserted] = links_.try_emplace(key, dict_.link_table_size());
		if (inserted) {
			auto* l = dict_.add_link_table();
			l->set_trace_id(tc.trace_id.data(), tc.trace_id.size());
			l->set_span_id(tc.span_id.data(), tc.span_id.size());
		}
		return it->second;
	}

private:
	profiles_v1::ProfilesDictionary& dict_;
	std::unordered_map<std::string, int32_t> strings_;
	std::unordered_map<std::string, int32_t> mappings_;
	std::unordered_map<std::string, int32_t> functions_;
	std::unordered_map<std::string, int32_t> locations_;
	std::unordered_map<std::string, int32_t> stacks_;
	std::unordered_map<std::string, int32_t> attrs_;
	std::unordered_map<std::string, int32_t> links_;
};

std::string span_name_for_event(const model::OffCPUEvent& ev) {
	if (ev.reason == model::OffCPUReason::gpu) {
		for (const auto& f : ev.stack) {
			if (f.module == "[gpu]" && f.function.starts_with("waiting on ")) {
				return "gpu.wait/" + f.function.substr(std::string_view("waiting on ").size());
			}
		}
		for (const auto& f : ev.stack) {
			if (f.kind == model::FrameKind::gpu_kernel && !f.function.empty()) {
				return "gpu.wait/" + f.function;
			}
		}
		return "gpu.wait";
	}
	if (ev.reason == model::OffCPUReason::preempted) {
		return "offcpu.preempted";
	}
	auto top = query::blocked_frame(model::symbols(ev.stack));
	if (!top.empty()) {
		if (auto backtick = top.find('`'); backtick != std::string::npos && backtick + 1 < top.size()) {
			top = top.substr(backtick + 1);
		}
		return "offcpu.blocked/" + top;
	}
	return "offcpu.blocked";
}

std::string collapse_stack(const model::Stack& s) {
	std::string out;
	for (size_t i = 0; i < s.size(); ++i) {
		if (i > 0) {
			out += ';';
		}
		out += s[i].symbol();
	}
	return out;
}

}  // namespace

grpcx::ClientConfig Options::grpc_client_config() const {
	grpcx::ClientConfig c;
	c.target = target;
	c.token = token;
	c.tls = tls;
	c.max_send_msg_bytes = max_send_msg_bytes;
	c.keepalive_time = keepalive_time;
	return c;
}

void Options::validate() const {
	if (protocol != "grpc" && protocol != "http_protobuf") {
		throw Error(std::format("otlp: unknown protocol \"{}\", available: [grpc http_protobuf]", protocol));
	}
	if (service_name.empty()) {
		throw Error("otlp: service_name is required");
	}
	if (timeout <= Duration(0)) {
		throw Error("otlp: timeout must be positive");
	}
	if (min_span_duration < Duration(0)) {
		throw Error("otlp: min_span_duration must be non-negative");
	}
	if (!export_profiles && !export_spans) {
		throw Error("otlp: at least one of export_profiles or export_spans must be enabled");
	}
	if (has_crlf(tenant_id) || has_crlf(token)) {
		throw Error("otlp: credentials or tenant_id contain invalid control characters");
	}
	for (const auto& [k, v] : headers) {
		if (!valid_header_name(k) || has_crlf(v)) {
			throw Error(std::format("otlp: invalid header \"{}\"", k));
		}
	}
	if (protocol == "grpc") {
		if (!username.empty() || !password.empty()) {
			throw Error("otlp: basic auth is only supported with protocol=http_protobuf");
		}
		grpc_client_config().validate();
	} else {
		if (!parse_http_url(url)) {
			throw Error(std::format("otlp: url \"{}\" must be an absolute http(s) URL", url));
		}
		if (!token.empty() && (!username.empty() || !password.empty())) {
			throw Error("otlp: token and basic auth cannot both be configured");
		}
		if (username.empty() && !password.empty()) {
			throw Error("otlp: username is required when password is set");
		}
	}
}

void decode_fields(config::Fields& f, Options& o) {
	f("protocol", o.protocol)("target", o.target)("url", o.url)("service_name", o.service_name)(
	        "tenant_id", o.tenant_id)("token", o.token)("username", o.username)("password", o.password)(
	        "headers", o.headers)("tls", o.tls)("max_send_msg_bytes", o.max_send_msg_bytes)(
	        "keepalive_time", o.keepalive_time)("timeout", o.timeout)("export_profiles", o.export_profiles)(
	        "export_spans", o.export_spans)("min_span_duration", o.min_span_duration);
}

Exporter::Exporter(Options o) : opts_(std::move(o)) {
	opts_.validate();
	if (opts_.protocol == "grpc") {
		channel_ = grpcx::dial(opts_.grpc_client_config());
		profiles_stub_ = ProfilesService::NewStub(channel_);
		traces_stub_ = TraceService::NewStub(channel_);
	} else {
		http_base_ = *parse_http_url(opts_.url);
	}
}

ExportProfilesServiceRequest Exporter::build_profiles(const model::Batch& b) const {
	ExportProfilesServiceRequest req;
	if (b.empty()) {
		return req;
	}
	DictionaryBuilder dict(*req.mutable_dictionary());

	struct Bucket {
		std::vector<const model::OffCPUSample*> offcpu_agg;
		std::vector<const model::OffCPUSample*> gpu_agg;
		std::vector<const model::OffCPUEvent*> offcpu_ev;
		std::vector<const model::OffCPUEvent*> gpu_ev;
	};
	std::map<PodContainerKey, Bucket> groups;
	for (const auto& s : b.offcpu) {
		auto& g = groups[key_for_task(s.task)];
		if (s.reason == model::OffCPUReason::gpu) {
			g.gpu_agg.push_back(&s);
		} else {
			g.offcpu_agg.push_back(&s);
		}
	}
	for (const auto& ev : b.events) {
		auto& g = groups[key_for_task(ev.task)];
		if (ev.reason == model::OffCPUReason::gpu) {
			g.gpu_ev.push_back(&ev);
		} else {
			g.offcpu_ev.push_back(&ev);
		}
	}
	if (groups.empty()) {
		req.clear_dictionary();
		return req;
	}

	const uint64_t win_start_ns = b.window_start != Time{} ? static_cast<uint64_t>(unix_nano(b.window_start)) : 0;
	const uint64_t win_dur_ns =
	        (b.window_end > b.window_start)
	                ? static_cast<uint64_t>(
	                          std::chrono::duration_cast<std::chrono::nanoseconds>(b.window_end - b.window_start)
	                                  .count())
	                : 0;

	size_t group_idx = 0;
	for (const auto& [pk, bucket] : groups) {
		auto* rp = req.add_resource_profiles();
		populate_resource(*rp->mutable_resource(), opts_, b.resource, pk);
		auto* sp = rp->add_scope_profiles();
		sp->mutable_scope()->set_name("etrace.offcpu");
		sp->mutable_scope()->set_version(b.resource.agent_version);

		auto init_profile = [&](std::string_view type_name, std::string_view granularity) {
			auto* prof = sp->add_profiles();
			const int32_t t_idx = dict.str(type_name);
			const int32_t u_idx = dict.str("nanoseconds");
			prof->mutable_sample_type()->set_type_strindex(t_idx);
			prof->mutable_sample_type()->set_unit_strindex(u_idx);
			prof->mutable_period_type()->set_type_strindex(t_idx);
			prof->mutable_period_type()->set_unit_strindex(u_idx);
			prof->set_period(1);
			prof->set_time_unix_nano(win_start_ns);
			prof->set_duration_nano(win_dur_ns);
			prof->set_profile_id(derive_id_bytes(
			        std::format("{}|{}|{}|{}", b.id, group_idx, type_name, granularity), 16));
			prof->add_attribute_indices(dict.str_attr("etrace.profile.granularity", granularity));
			return prof;
		};

		auto emit_agg = [&](const std::vector<const model::OffCPUSample*>& samples,
		                    std::string_view type_name) {
			if (samples.empty()) {
				return;
			}
			auto* prof = init_profile(type_name, "aggregated");
			for (const auto* s : samples) {
				auto* smp = prof->add_samples();
				smp->set_stack_index(dict.stack(s->stack, s->chain));
				if (!s->task.comm.empty()) {
					smp->add_attribute_indices(dict.str_attr("thread.name", s->task.comm));
				}
				smp->add_attribute_indices(dict.str_attr("etrace.reason", model::to_string(s->reason)));
				smp->add_attribute_indices(
				        dict.int_attr("etrace.wait_count", static_cast<int64_t>(s->count)));
				smp->add_values(static_cast<int64_t>(s->blocked_ns));
			}
		};

		auto emit_events = [&](const std::vector<const model::OffCPUEvent*>& events,
		                       std::string_view type_name) {
			if (events.empty()) {
				return;
			}
			auto* prof = init_profile(type_name, "events");
			for (const auto* ev : events) {
				const auto dur_ns = std::max<int64_t>(
				        0,
				        std::chrono::duration_cast<std::chrono::nanoseconds>(ev->duration()).count());
				auto* smp = prof->add_samples();
				smp->set_stack_index(dict.stack(ev->stack, ev->chain));
				smp->set_link_index(dict.link(ev->trace));
				if (!ev->task.comm.empty()) {
					smp->add_attribute_indices(dict.str_attr("thread.name", ev->task.comm));
				}
				if (ev->task.tid != 0) {
					smp->add_attribute_indices(
					        dict.int_attr("thread.id", static_cast<int64_t>(ev->task.tid)));
				}
				smp->add_attribute_indices(
				        dict.str_attr("etrace.reason", model::to_string(ev->reason)));
				smp->add_values(dur_ns);
				smp->add_timestamps_unix_nano(
				        static_cast<uint64_t>(std::max<int64_t>(0, unix_nano(ev->start))));
			}
		};

		emit_agg(bucket.offcpu_agg, "off_cpu");
		emit_agg(bucket.gpu_agg, "gpu_wait");
		emit_events(bucket.offcpu_ev, "off_cpu");
		emit_events(bucket.gpu_ev, "gpu_wait");
		++group_idx;
	}
	return req;
}

ExportTraceServiceRequest Exporter::build_traces(const model::Batch& b) const {
	ExportTraceServiceRequest req;
	std::map<PodContainerKey, std::vector<std::pair<size_t, const model::OffCPUEvent*>>> groups;
	for (size_t i = 0; i < b.events.size(); ++i) {
		const auto& ev = b.events[i];
		if (!ev.trace.valid() || ev.trace.span_id == std::array<uint8_t, 8>{}) {
			continue;
		}
		if (ev.duration() < opts_.min_span_duration) {
			continue;
		}
		groups[key_for_task(ev.task)].emplace_back(i, &ev);
	}
	if (groups.empty()) {
		return req;
	}

	for (const auto& [pk, items] : groups) {
		auto* rs = req.add_resource_spans();
		populate_resource(*rs->mutable_resource(), opts_, b.resource, pk);
		auto* ss = rs->add_scope_spans();
		ss->mutable_scope()->set_name("etrace.offcpu");
		ss->mutable_scope()->set_version(b.resource.agent_version);

		for (const auto& [idx, ev] : items) {
			auto* sp = ss->add_spans();
			sp->set_trace_id(ev->trace.trace_id.data(), ev->trace.trace_id.size());
			sp->set_parent_span_id(ev->trace.span_id.data(), ev->trace.span_id.size());
			const auto start_ns = static_cast<uint64_t>(std::max<int64_t>(0, unix_nano(ev->start)));
			const auto end_ns = static_cast<uint64_t>(std::max<int64_t>(0, unix_nano(ev->end)));
			sp->set_span_id(
			        derive_id_bytes(std::format("{}|{}|{}|{}|{}|{}|{}", b.id, idx, ev->trace.trace_id_hex(),
			                                    ev->trace.span_id_hex(), ev->task.tid, start_ns, end_ns),
			                        8));
			sp->set_name(span_name_for_event(*ev));
			sp->set_kind(trace_v1::Span::SPAN_KIND_INTERNAL);
			sp->set_start_time_unix_nano(start_ns);
			sp->set_end_time_unix_nano(std::max(start_ns, end_ns));

			auto* attrs = sp->mutable_attributes();
			add_str_kv(attrs, "etrace.reason", model::to_string(ev->reason));
			add_int_kv(attrs, "process.pid", static_cast<int64_t>(ev->task.pid));
			add_int_kv(attrs, "thread.id", static_cast<int64_t>(ev->task.tid));
			add_str_kv(attrs, "thread.name", ev->task.comm);
			if (!ev->stack.empty()) {
				add_str_kv(attrs, "code.function", query::blocked_frame(model::symbols(ev->stack)));
				add_str_kv(attrs, "etrace.stack", collapse_stack(ev->stack));
			}
			if (!ev->chain.empty()) {
				add_int_kv(attrs, "etrace.wakeup_hops", static_cast<int64_t>(ev->chain.size()));
				add_str_kv(attrs, "etrace.waker.comm", ev->chain.front().task.comm);
			}
			if (ev->reason == model::OffCPUReason::gpu) {
				add_str_kv(attrs, "etrace.gpu.stream", std::format("{:#x}", ev->gpu.stream));
				add_int_kv(attrs, "etrace.gpu.launches", static_cast<int64_t>(ev->gpu.launches));
			}

			for (size_t hop_i = 0; hop_i < ev->chain.size(); ++hop_i) {
				const auto& hop = ev->chain[hop_i];
				if (!hop.trace.valid() || hop.trace.span_id == std::array<uint8_t, 8>{}) {
					continue;
				}
				auto* link = sp->add_links();
				link->set_trace_id(hop.trace.trace_id.data(), hop.trace.trace_id.size());
				link->set_span_id(hop.trace.span_id.data(), hop.trace.span_id.size());
				add_int_kv(link->mutable_attributes(), "etrace.hop.index", static_cast<int64_t>(hop_i));
				add_str_kv(link->mutable_attributes(), "etrace.hop.comm", hop.task.comm);
			}
		}
	}
	return req;
}

void Exporter::export_grpc(std::stop_token st, const ExportProfilesServiceRequest* profiles,
                           const ExportTraceServiceRequest* traces) {
	auto prepare_ctx = [&](grpc::ClientContext& ctx) {
		ctx.set_deadline(std::chrono::system_clock::now() + opts_.timeout);
		if (!opts_.token.empty()) {
			ctx.AddMetadata("authorization", "Bearer " + opts_.token);
		}
		if (!opts_.tenant_id.empty()) {
			ctx.AddMetadata("x-scope-orgid", opts_.tenant_id);
		}
		for (const auto& [k, v] : opts_.headers) {
			ctx.AddMetadata(lower_ascii(k), v);
		}
	};
	auto check_status = [](const grpc::Status& status, std::string_view signal) {
		if (status.ok()) {
			return;
		}
		auto msg = std::format("otlp {} rpc error: code = {} desc = {}", signal,
		                       static_cast<int>(status.error_code()), status.error_message());
		switch (status.error_code()) {
			case grpc::StatusCode::INVALID_ARGUMENT:
			case grpc::StatusCode::UNIMPLEMENTED:
				throw PermanentError(msg);
			default:
				throw Error(msg);
		}
	};

	if (profiles && profiles->resource_profiles_size() > 0) {
		grpc::ClientContext ctx;
		prepare_ctx(ctx);
		std::stop_callback cancel(st, [&ctx] { ctx.TryCancel(); });
		ExportProfilesServiceResponse resp;
		check_status(profiles_stub_->Export(&ctx, *profiles, &resp), "profiles");
	}
	if (traces && traces->resource_spans_size() > 0) {
		grpc::ClientContext ctx;
		prepare_ctx(ctx);
		std::stop_callback cancel(st, [&ctx] { ctx.TryCancel(); });
		ExportTraceServiceResponse resp;
		check_status(traces_stub_->Export(&ctx, *traces, &resp), "traces");
	}
}

void Exporter::export_http(const ExportProfilesServiceRequest* profiles, const ExportTraceServiceRequest* traces) {
	httplib::Client cli(http_base_->origin());
	auto usecs = std::chrono::duration_cast<std::chrono::microseconds>(opts_.timeout);
	cli.set_connection_timeout(usecs);
	cli.set_read_timeout(usecs);
	cli.set_write_timeout(usecs);
	if (!opts_.username.empty()) {
		cli.set_basic_auth(opts_.username, opts_.password);
	}
	httplib::Headers headers;
	if (!opts_.token.empty()) {
		headers.emplace("Authorization", "Bearer " + opts_.token);
	}
	if (!opts_.tenant_id.empty()) {
		headers.emplace("X-Scope-OrgID", opts_.tenant_id);
	}
	for (const auto& [k, v] : opts_.headers) {
		headers.emplace(k, v);
	}

	auto post_proto = [&](std::string_view suffix, const std::string& payload, std::string_view signal) {
		auto res = cli.Post(http_base_->path + std::string(suffix), headers, payload, "application/x-protobuf");
		if (!res) {
			throw Error(std::format("otlp {}: {}", signal, httplib::to_string(res.error())));
		}
		if (res->status < 300) {
			return;
		}
		auto err = std::format("otlp {}: {} {}: {}", signal, res->status, httplib::status_message(res->status),
		                       res->body.substr(0, 1024));
		if (res->status == 429 || res->status >= 500) {
			throw Error(err);
		}
		throw PermanentError(err);
	};

	if (profiles && profiles->resource_profiles_size() > 0) {
		std::string body;
		if (!profiles->SerializeToString(&body)) {
			throw PermanentError("otlp profiles: serialize failed");
		}
		post_proto("/v1development/profiles", body, "profiles");
	}
	if (traces && traces->resource_spans_size() > 0) {
		std::string body;
		if (!traces->SerializeToString(&body)) {
			throw PermanentError("otlp traces: serialize failed");
		}
		post_proto("/v1/traces", body, "traces");
	}
}

void Exporter::export_batch(std::stop_token st, const model::Batch& b) {
	if (b.empty()) {
		return;
	}
	ExportProfilesServiceRequest profiles;
	ExportTraceServiceRequest traces;
	try {
		if (opts_.export_profiles) {
			profiles = build_profiles(b);
		}
		if (opts_.export_spans) {
			traces = build_traces(b);
		}
	} catch (const std::exception& e) {
		throw PermanentError(e.what());
	}
	if (profiles.resource_profiles_size() == 0 && traces.resource_spans_size() == 0) {
		return;
	}
	if (opts_.protocol == "grpc") {
		export_grpc(st, opts_.export_profiles ? &profiles : nullptr, opts_.export_spans ? &traces : nullptr);
	} else {
		export_http(opts_.export_profiles ? &profiles : nullptr, opts_.export_spans ? &traces : nullptr);
	}
}

}  // namespace etrace::agent::otlp
