#pragma once

#include <cstdint>
#include <filesystem>
#include <string>
#include <vector>

#include "causality/v1/events.pb.h"
#include "core/causality/contracts.h"

namespace etrace::agent {

struct ProbeEnvironment {
	std::string sys_btf_path = "/sys/kernel/btf/vmlinux";
	std::string tracefs_events_path = "/sys/kernel/tracing/events";
	std::string cgroup_root = "/sys/fs/cgroup";
	std::string proc_root = "/proc";
	bool has_bpf_perm = false;
	bool has_uprobe_cookie = false;
	bool has_cuda_lib = false;
	bool has_nccl_lib = false;
	bool has_cupti_lib = false;
};

struct CapabilityReport {
	bool btf_available = false;
	bool sched_tracepoints = false;
	bool uprobe_cookie = false;
	bool cgroup_v2_cpu_stat = false;
	bool host_gpu = false;
	bool nccl = false;
	bool cupti = false;
	std::vector<causality::v1::SourceCapability> sources;
};

CapabilityReport probe_capabilities(const ProbeEnvironment& env);

causality::v1::Event make_capability_event(const causality::v1::EventId& id, std::string_view host_id,
                                           std::string_view job_id, uint64_t raw_ns,
                                           const CapabilityReport& report);

}  // namespace etrace::agent
