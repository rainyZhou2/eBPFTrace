#include "graph_worker/evidence_metrics.h"

#include <algorithm>
#include <map>
#include <set>
#include <string_view>

#include "core/causality/facts.h"

namespace etrace::causality {
namespace {
std::string provider_label(std::string_view name) {
	if (name == "etrace.offcpu")
		return "offcpu";
	static const std::set<std::string_view> known{
	        "etrace-linux",      "etrace-cupti",           "etrace-nccl",      "etrace-rdma",
	        "etrace-storage",    "etrace-workload",        "etrace-transport", "etrace-pytorch",
	        "etrace-pytorch-fr", "etrace-device-coverage", "etrace-agent"};
	return known.contains(name) ? std::string(name.substr(7)) : "other";
}

std::string operation_label(std::string op) {
	std::erase_if(op, [](char ch) { return ch == '_' || ch == '-'; });
	for (char& ch : op)
		if (ch >= 'A' && ch <= 'Z')
			ch += 'a' - 'A';
	static const std::set<std::string_view> known{"allreduce", "broadcast", "reducescatter", "reduce",
	                                              "allgather", "alltoall",  "send",          "recv",
	                                              "gather",    "scatter",   "barrier",       "pointtopoint"};
	return known.contains(op) ? op : "other";
}

const char* closure_state(const v1::CollectiveSummary& group, bool truncated) {
	if (group.descriptor_conflict())
		return "conflict";
	if (truncated || group.incomplete() || !group.missing_ranks().empty() ||
	    (group.aggregate_ids().empty() && group.propagation().empty()))
		return "partial";
	return "closed";
}
}  // namespace

EvidenceMetrics::EvidenceMetrics(telemetry::Registry& reg)
    : gaps(reg.counter_family("etrace_evidence_gaps_total")),
      coverage(reg.counter_family("etrace_coverage_windows_total")),
      closure(reg.counter_family("etrace_collective_closure_total")) {}

void EvidenceMetrics::observe(const v1::Diagnosis& d, const v1::WindowInput& input) {
	for (const auto& gap : d.evidence_gaps()) {
		std::set<std::string> providers;
		for (const auto& provider : gap.required_providers())
			providers.insert(provider_label(provider));
		if (providers.empty())
			providers.insert("unknown");
		const auto& code = gap.code();
		auto reason = code.starts_with("missing_")                 ? "missing"
		              : code.find("budget") != std::string::npos   ? "budget"
		              : code.find("clock") != std::string::npos    ? "clock"
		              : code.find("conflict") != std::string::npos ? "conflict"
		                                                           : "unverified";
		for (const auto& provider : providers)
			gaps.Add({{"provider", provider}, {"reason", reason}}).Increment();
	}
	for (const auto& c : d.coverage_assessments()) {
		static const std::set<std::string_view> known{"VERIFIED", "PARTIAL", "CONFLICT", "UNKNOWN"};
		const auto state = known.contains(c.state()) ? c.state() : "UNKNOWN";
		if (c.scope().kind() == "gpu_partition" || c.scope().kind() == "gpu") {
			const bool progress_only = state == "PARTIAL" && c.reason_codes_size() == 1 &&
			                           c.reason_codes(0) == "communication_progress_unknown" &&
			                           c.evidence_refs_size() >= 2;
			for (const auto* activity : {"compute", "copy"})
				coverage.Add({{"activity_class", activity},
				              {"state", progress_only ? "VERIFIED" : state}})
				        .Increment();
			coverage.Add({{"activity_class", "communication"}, {"state", state}}).Increment();
		} else {
			coverage.Add({{"activity_class", "unknown"}, {"state", state}}).Increment();
		}
	}
	if (d.collectives().empty())
		return;
	std::map<EventKey, std::string_view> operations;
	for (const auto& event : input.events())
		if (event.has_collective())
			operations.emplace(key(event.id()), event.collective().operation().name());
	for (const auto& group : d.collectives()) {
		std::set<uint32_t> ranks(group.missing_ranks().begin(), group.missing_ranks().end());
		std::string operation = "unknown";
		for (const auto& phase : group.phases()) {
			ranks.insert(phase.rank());
			if (operation == "unknown") {
				auto found = operations.find(key(phase.evidence()));
				if (found != operations.end())
					operation = operation_label(std::string(found->second));
			}
		}
		const auto count = ranks.size();
		const auto size = !count || d.truncated() ? "unknown"
		                  : count <= 16           ? "small"
		                  : count <= 256          ? "medium"
		                                          : "large";
		closure.Add({{"operation", operation},
		             {"state", closure_state(group, d.truncated())},
		             {"size_bucket", size}})
		        .Increment();
	}
}
}  // namespace etrace::causality
