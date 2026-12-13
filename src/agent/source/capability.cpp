#include "agent/source/capability.h"

#include <filesystem>

namespace etrace::agent {
namespace {

namespace fs = std::filesystem;

bool path_exists(const std::string& p) {
	std::error_code ec;
	return !p.empty() && fs::exists(p, ec);
}

causality::v1::SourceCapability make_source(std::string name, bool active, bool configurable,
                                            uint32_t est_eps, std::string unavailable_reason,
                                            std::vector<std::string> resolves,
                                            std::vector<std::string> prerequisites = {},
                                            std::string exclusivity_group = {}) {
	causality::v1::SourceCapability s;
	s.set_name(std::move(name));
	s.set_active(active);
	s.set_configurable(configurable);
	s.set_estimated_events_per_second(est_eps);
	s.set_unavailable_reason(std::move(unavailable_reason));
	for (auto& r : resolves) {
		s.add_resolves(std::move(r));
	}
	for (auto& p : prerequisites) {
		s.add_prerequisites(std::move(p));
	}
	if (!exclusivity_group.empty()) {
		s.set_exclusivity_group(std::move(exclusivity_group));
	}
	return s;
}

}  // namespace

CapabilityReport probe_capabilities(const ProbeEnvironment& env) {
	CapabilityReport r;
	r.btf_available = path_exists(env.sys_btf_path);
	r.sched_tracepoints = path_exists(env.tracefs_events_path + "/sched/sched_switch") &&
	                      path_exists(env.tracefs_events_path + "/sched/sched_waking");
	r.uprobe_cookie = env.has_uprobe_cookie;
	r.cgroup_v2_cpu_stat = path_exists(env.cgroup_root + "/cgroup.controllers") &&
	                       path_exists(env.cgroup_root + "/cpu.stat");
	r.host_gpu = r.btf_available && env.has_bpf_perm && env.has_uprobe_cookie && env.has_cuda_lib;
	r.nccl = env.has_nccl_lib;
	r.cupti = env.has_cupti_lib;

	const bool base_ok = env.has_bpf_perm && r.btf_available && r.sched_tracepoints;
	const std::string base_reason = !env.has_bpf_perm       ? "missing_bpf_capability"
	                                : !r.btf_available    ? "missing_btf"
	                                : !r.sched_tracepoints ? "missing_sched_tracepoints"
	                                                       : "";

	r.sources.push_back(make_source("sched_base", base_ok, false, 500, base_reason,
	                                {"incomplete_execution_model", "missing_prerequisite"}));

	r.sources.push_back(make_source("cgroup_quota", r.cgroup_v2_cpu_stat && base_ok, true, 100,
	                                r.cgroup_v2_cpu_stat ? base_reason : "missing_cgroup_v2_cpu_stat",
	                                {"incomplete_wait_predicate"}, {"sched_base"}));

	r.sources.push_back(make_source("futex_sync", base_ok, true, 400, base_reason,
	                                {"unverified_resource_lifetime", "unsupported_dependency_binding"},
	                                {"sched_base"}));

	r.sources.push_back(make_source("cuda_host_uprobe", false, r.host_gpu, 300,
	                                r.host_gpu ? "" : "missing_cuda_or_uprobe_cookie",
	                                {"missing_cuda_stream_order", "incomplete_execution_model"},
	                                {"sched_base"}));

	r.sources.push_back(make_source("cupti_activity", false, r.cupti, 600,
	                                r.cupti ? "" : "missing_cupti_adapter",
	                                {"missing_device_activity", "incomplete_execution_model"},
	                                {"cuda_host_uprobe"}));

	r.sources.push_back(make_source("nccl_profiler", false, r.nccl, 200,
	                                r.nccl ? "" : "missing_nccl_library",
	                                {"incomplete_collective", "missing_collective_phase_dependency"}));

	return r;
}

causality::v1::Event make_capability_event(const causality::v1::EventId& id, std::string_view host_id,
                                           std::string_view job_id, uint64_t raw_ns,
                                           const CapabilityReport& report) {
	causality::v1::Event ev;
	*ev.mutable_id() = id;
	ev.set_schema_version(1);
	ev.set_host_id(std::string(host_id));
	ev.set_job_id(std::string(job_id));
	ev.set_provider("etrace-agent");
	ev.mutable_stamp()->set_domain("monotonic");
	ev.mutable_stamp()->set_raw_ns(raw_ns);
	ev.mutable_stamp()->set_normalized_ns(static_cast<int64_t>(raw_ns));
	ev.mutable_stamp()->set_uncertainty_ns(0);

	auto* cap = ev.mutable_capabilities();
	for (const auto& src : report.sources) {
		*cap->add_sources() = src;
	}
	return ev;
}

}  // namespace etrace::agent
