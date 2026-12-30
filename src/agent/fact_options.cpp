#include "agent/fact_options.h"

#include <google/protobuf/json/json.h>
#include <sys/utsname.h>
#include <algorithm>
#include <filesystem>
#include <set>

#include "agent/policy/cluster_profile.h"
#include "agent/source/linux/catalog.h"
#include "agent/source/sdk_socket.h"
#include "analysis/probe_cost.h"
#include "core/causality/ingest.h"
#include "platform/error.h"

namespace etrace::agent {
namespace v1 = causality::v1;

void decode_fields(config::Fields& f, FactBatchPolicy& p) {
	f("max_events", p.max_events)("max_bytes", p.max_bytes)("max_delay", p.max_delay);
}

void FactBatchPolicy::validate() const {
	if (!max_events || max_events > causality::kFactBatchLimit || max_bytes < FactPipelineConfig::min_batch_bytes ||
	    max_bytes > causality::kFactBatchBytes || max_delay < 1ms || max_delay > 250ms)
		throw Error("invalid fact batch count, size or flush interval");
}

size_t FactOptions::batch_bytes(int transport_limit) const {
	const auto reserved = trigger_reserve();
	if (transport_limit < static_cast<int>(FactPipelineConfig::min_batch_bytes + reserved))
		throw Error("fact transport cannot fit a 64 KiB event plus metadata and trigger");
	const auto limit = std::min(causality::kFactBatchBytes, static_cast<size_t>(transport_limit));
	return std::min(batch.max_bytes, limit - reserved);
}

void decode_fields(config::Fields& f, FactOptions& o) {
	f("cluster_tier", o.cluster_tier)("sdk_receive_batch", o.sdk_receive_batch)("batch", o.batch);
	if (!o.cluster_tier.empty()) {
		policy::apply_cluster_tier(o.cluster_tier, o);
	}
	f("job_id", o.job_id)("sdk_socket", o.sdk_socket)("sdk_peer_pid", o.sdk_peer_pid)(
	        "linux_events", o.linux_events)("target_pid", o.target_pid)("events_per_second", o.events_per_second)(
	        "clock_error_ns", o.clock_error_ns)("adaptive", o.adaptive)("allowed_probes", o.allowed_probes)(
	        "startup_probes", o.startup_probes)("kill_file", o.kill_file)(
	        "trusted_stall_socket", o.trusted_stall_socket)("trusted_stall_pid", o.trusted_stall_pid)(
	        "storage_source_pid", o.storage_source_pid)("clock_mode", o.clock_mode)("clock_file", o.clock_file)(
	        "auto_followups", o.auto_followups)("probe_cooldown", o.probe_cooldown)(
	        "max_probe_jitter", o.max_probe_jitter)("max_active_sources", o.max_active_sources)(
	        "history_capacity", o.history_capacity)("trigger_wait_ns", o.trigger_wait_ns)(
	        "trigger_p99_ns", o.trigger_p99_ns)("trigger_step_ns", o.slo.step_ns)("trigger_ttft_ns", o.slo.ttft_ns)(
	        "trigger_tpot_ns", o.slo.tpot_ns)("max_rss_bytes", o.max_rss_bytes)("max_map_bytes", o.max_map_bytes)(
	        "max_export_bytes_per_second", o.max_export_bytes_per_second)("max_cpu_ratio", o.max_cpu_ratio)(
	        "max_bpf_cpu_ratio", o.max_bpf_cpu_ratio)("require_bpf_measurement", o.require_bpf_measurement);
	std::string json;
	f("probe_profile_json", json);
	if (!json.empty()) {
		if (json.size() > 32768 ||
		    !google::protobuf::json::JsonStringToMessage(json, &o.probe_profile.emplace()).ok())
			throw Error("invalid probe_profile_json");
	}
}

void FactOptions::validate() const {
	batch.validate();
	if (!sdk_receive_batch || sdk_receive_batch > SdkSocket::max_receive_batch)
		throw Error("invalid SDK receive batch");
	if (probe_profile) {
		struct utsname system{};
		v1::CapabilitySnapshot caps;
		*caps.mutable_profile() = *probe_profile;
		if (!causality::ProbeBudget(caps).valid() || probe_profile->job_id() != job_id ||
		    ::uname(&system) != 0 || probe_profile->kernel() != system.release)
			throw Error("invalid probe cost profile or kernel and job mismatch");
	}
	if (!policy::parse_cluster_tier(cluster_tier))
		throw Error("cluster_tier must be small, medium or large");
	if (!max_active_sources || max_active_sources > 32 || history_capacity > 65536 ||
	    max_probe_jitter < Duration(0) || max_probe_jitter > 60s)
		throw Error("invalid probe source cap, history capacity or jitter");
	if (job_id.empty() || job_id.size() > 128 ||
	    job_id.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-") !=
	            std::string::npos)
		throw Error("causality.job_id must be a job attempt identifier");
	if (sdk_peer_pid && (sdk_peer_pid > INT32_MAX || sdk_peer_pid != target_pid || storage_source_pid ||
	                     !std::filesystem::path(sdk_socket).is_absolute()))
		throw Error("sdk_peer_pid requires a matching target_pid and a dedicated absolute SDK socket");
	if (linux_events && (!target_pid || target_pid > INT32_MAX))
		throw Error("linux_events requires a positive target_pid");
	if (!events_per_second || events_per_second > 100000 || clock_error_ns > 60000000000ULL)
		throw Error("invalid causality clock or source budget");
	if (storage_source_pid && (storage_source_pid > INT32_MAX || storage_source_pid == trusted_stall_pid ||
	                           !std::filesystem::path(sdk_socket).is_absolute()))
		throw Error("storage source requires sdk_socket and a PID distinct from the coverage attestor");
	if ((trusted_stall_socket.empty() != (!trusted_stall_pid)) || trusted_stall_pid > INT32_MAX ||
	    (!trusted_stall_socket.empty() &&
	     (!std::filesystem::path(trusted_stall_socket).is_absolute() || trusted_stall_socket == sdk_socket)))
		throw Error("device coverage requires a separate socket and trusted producer PID");
	if ((clock_mode != "configured" && clock_mode != "kernel" && clock_mode != "file") ||
	    (clock_mode == "file" ? !std::filesystem::path(clock_file).is_absolute() : !clock_file.empty()))
		throw Error("invalid host clock source");
	if (probe_cooldown < 1s || probe_cooldown > 300s || !(max_cpu_ratio > 0 && max_cpu_ratio <= 1024) ||
	    !(max_bpf_cpu_ratio > 0 && max_bpf_cpu_ratio <= 1024) || trigger_wait_ns > 60000000000ULL ||
	    trigger_p99_ns > 60000000000ULL || (!adaptive && triggers()) ||
	    (slo.enabled() &&
	     (sdk_socket.empty() || std::max({slo.step_ns, slo.ttft_ns, slo.tpot_ns}) > 60000000000ULL)))
		throw Error("invalid adaptive budget or trigger");
	if (adaptive && (!linux_events || allowed_probes.empty() || !startup_probes.empty()))
		throw Error("adaptive probing needs linux_events, an allowlist and no static deep probes");
	if (!linux_events && !startup_probes.empty())
		throw Error("startup_probes require linux_events");
	if (!kill_file.empty() && !std::filesystem::path(kill_file).is_absolute())
		throw Error("kill_file must be absolute");
	for (const auto& probes : {allowed_probes, startup_probes}) {
		std::set<std::string> names;
		for (const auto& name : probes) {
			if (!names.insert(name).second ||
			    (name == "sched_base" ||
			     (name != linux_source::sync_alias &&
			      std::ranges::find(linux_source::names, name) == linux_source::names.end())))
				throw Error("invalid or repeated Linux probe");
		}
	}
}

}  // namespace etrace::agent
