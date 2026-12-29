#include "graph_worker/evidence_metrics.h"

#include <algorithm>
#include <map>
#include <set>
#include <string_view>

#include "analysis/device_coverage.h"
#include "core/causality/facts.h"
#include "platform/digest.h"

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

struct ObservedWindow {
	TimeSlices spans;
	bool conflict = false;
	bool blocked = false;
	const v1::Event* open = nullptr;
	const v1::Event* close = nullptr;
	std::vector<const v1::Event*> records;
};

using ActivityWindows = std::map<std::pair<std::string_view, std::string_view>, ObservedWindow>;

bool verify_stream(ObservedWindow& window, const v1::WindowInput& input) {
	if (window.blocked || window.conflict || !window.open || !window.close)
		return false;
	const auto& first = *window.open;
	const auto& last = *window.close;
	const auto& header = first.coverage_manifest();
	const auto& footer = last.coverage_manifest();
	if (header.dropped() || footer.dropped() || header.sampled() || footer.sampled() || !header.exclusive() ||
	    !footer.exclusive() || !footer.has_agent_persisted() || !footer.has_agent_received())
		return false;
	const auto left = time_range(first.stamp()), right = time_range(last.stamp()),
	           mark = time_range(footer.watermark());
	if (!left || !right || !mark || left->earliest < input.begin_ns() || right->latest >= input.end_ns())
		return false;
	const auto count = footer.event_count();
	window.conflict = true;
	if (first.host_id() != last.host_id() || first.id().source_instance() != last.id().source_instance() ||
	    key(header.scope()) != key(footer.scope()) || count != footer.last_seq() ||
	    count != footer.agent_received() || count != footer.agent_persisted() || count != window.records.size() ||
	    !elapsed(first.stamp(), footer.watermark()).value_or(0) || !elapsed(footer.watermark(), last.stamp()) ||
	    left->latest >= mark->earliest || mark->latest > right->earliest)
		return false;
	std::string bytes;
	auto field = [&](std::string_view value) {
		bytes += std::to_string(value.size()) + ":";
		bytes += value;
	};
	auto number = [&](auto value) { field(std::to_string(value)); };
	field("source-coverage/1");
	field(header.scope().kind());
	field(first.host_id());
	field(first.job_id());
	field(header.source());
	field(first.id().source_instance());
	number(header.epoch());
	number(count);
	for (const auto* stamp : {&first.stamp(), &footer.watermark(), &last.stamp()})
		number(stamp->raw_ns());
	const bool cpu = header.scope().kind() == "cpu_scheduler";
	uint64_t sequence = 0;
	for (const auto* event : window.records) {
		const auto& row = *event;
		const auto& stamp = row.stamp();
		const auto& finish = end(row) ? *end(row) : stamp;
		const auto begin = time_range(stamp), stop = time_range(finish);
		const auto& id = cpu ? row.actor() : row.execution_scope().process();
		if (row.host_id() != first.host_id() || row.id().sequence() != ++sequence || !valid(row) ||
		    !stable(id) || id.scope() != first.host_id() || !begin || !stop || !elapsed(stamp, finish) ||
		    begin->earliest < left->latest || stop->latest > mark->earliest ||
		    stamp.calibration_epoch() != window.records.front()->stamp().calibration_epoch() ||
		    stamp.domain() != window.records.front()->stamp().domain() ||
		    row.policy_epoch() != window.records.front()->policy_epoch())
			return false;
		number(sequence);
		if (cpu) {
			if (row.probe_source() != "sched_base" || id.kind() != "thread")
				return false;
			if (row.has_lifecycle()) {
				const auto action = row.lifecycle().action();
				if (key(row.lifecycle().resource()) != key(id) ||
				    (action != v1::ResourceLifecycle::CREATE &&
				     action != v1::ResourceLifecycle::DESTROY))
					return false;
				field(v1::ResourceLifecycle::Action_Name(action));
			} else if (row.has_transition())
				field("transition");
			else if (row.has_wait())
				field("SCHED_WAKE");
			else
				field(v1::WorkKind_Name(row.execution().kind()));
		} else {
			if (!row.storage_io().attempt() || row.storage_io().request_id().empty() ||
			    !same_process(row.execution_scope(), window.records.front()->execution_scope()))
				return false;
			field(v1::StorageIO::Phase_Name(row.storage_io().phase()));
			field(row.storage_io().request_id());
			number(row.storage_io().attempt());
		}
		field(id.opaque_id());
		number(id.generation());
		for (const auto* t : {&stamp, &finish}) {
			field(t->domain());
			number(t->raw_ns());
			number(t->calibration_epoch());
			number(t->normalized_ns());
			number(t->uncertainty_ns());
		}
	}
	window.conflict = footer.digest() != sha256_hex(bytes);
	return !window.conflict && !window.spans.empty();
}

ActivityWindows observed_windows(const v1::WindowInput& input) {
	ActivityWindows windows;
	std::map<EventKey, const v1::Event*> seen;
	std::set<std::string_view> conflicts, gaps;
	std::map<std::string_view, size_t> totals;
	bool lost = false;
	for (const auto& e : input.events()) {
		if (e.job_id() != input.job_id() || !valid(e.id())) {
			conflicts.insert(e.id().source_instance());
			continue;
		}
		if (e.has_gap()) {
			if (e.gap().affected_source().empty())
				lost = true;
			gaps.insert(e.gap().affected_source());
			gaps.insert(e.id().source_instance());
		}
		auto [previous, inserted] = seen.emplace(key(e.id()), &e);
		if (!inserted && previous->second->SerializeAsString() != e.SerializeAsString())
			conflicts.insert(e.id().source_instance());
	}
	for (const auto& [id, event] : seen) {
		const auto& e = *event;
		++totals[id.first];
		if (e.has_coverage_manifest()) {
			const auto& m = e.coverage_manifest();
			const auto& kind = m.scope().kind();
			if (kind != "cpu_scheduler" && kind != "storage_request")
				continue;
			auto& window = windows[{kind, m.source()}];
			auto& slot = m.close_kind() == v1::CoverageManifest::OPEN ? window.open : window.close;
			if (slot || !valid(e) || conflicts.contains(id.first))
				window.conflict = true;
			else
				slot = &e;
			window.blocked |= gaps.contains(id.first);
			continue;
		}
		const bool cpu =
		        e.provider() == "etrace-linux" &&
		        (e.has_transition() || (e.has_lifecycle() && e.probe_source() == "sched_base") ||
		         e.execution().kind() == v1::CPU_EXECUTION || e.execution().kind() == v1::CPU_RUNNABLE ||
		         e.wait().completion_relation() == v1::SCHED_WAKE);
		if (!cpu && !(e.provider() == "etrace-storage" && e.has_storage_io()))
			continue;
		auto& window = windows[{cpu ? "cpu_scheduler" : "storage_request", e.id().source_instance()}];
		window.records.push_back(&e);
		const auto* finish = end(e);
		if (!finish || (cpu && !stable(e.actor())) ||
		    (!cpu && (e.storage_io().request_id().empty() || !e.storage_io().attempt())))
			continue;
		const auto begin = time_range(start(e)), stop = time_range(*finish);
		if (!begin || !stop)
			continue;
		if (stop->latest < begin->earliest || !elapsed(start(e), *finish)) {
			window.conflict = true;
			continue;
		}
		if (valid(e))
			window.spans.emplace_back(std::max(input.begin_ns(), begin->latest),
			                          std::min(input.end_ns(), stop->earliest));
	}
	for (auto& [key, window] : windows) {
		const auto source = key.second;
		window.conflict |= conflicts.contains(source);
		window.blocked |= lost || gaps.contains(source) || totals[source] != window.records.size() ||
		                  (window.open && totals[window.open->id().source_instance()] != 2);
	}
	return windows;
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
      observed(reg.counter_family("etrace_coverage_observed_seconds_total")),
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
	const bool complete = !d.truncated() && !input.truncated() && !input.targeted_slice() &&
	                      !d.coverage().conflicting_ids() && !d.coverage().rejected_events();
	for (auto& [source, data] : observed_windows(input)) {
		merge_slices(data.spans);
		const bool verified = complete && verify_stream(data, input);
		const auto state = verified             ? "VERIFIED"
		                   : data.conflict      ? "CONFLICT"
		                   : data.spans.empty() ? "UNKNOWN"
		                                        : "PARTIAL";
		const std::string label(source.first);
		coverage.Add({{"activity_class", label}, {"state", state}}).Increment();
		if (!data.conflict && !data.spans.empty()) {
			double seconds = 0;
			for (const auto& [a, b] : data.spans)
				seconds += static_cast<double>(distance(a, b)) / 1e9;
			observed.Add({{"activity_class", label}}).Increment(seconds);
		}
	}
	for (const auto& c : d.coverage_assessments()) {
		static const std::set<std::string_view> known{"VERIFIED", "PARTIAL", "CONFLICT", "UNKNOWN"};
		const auto state = known.contains(c.state()) ? c.state() : "UNKNOWN";
		if (c.scope().kind() == "gpu_partition" || c.scope().kind() == "gpu") {
			const bool progress_only =
			        c.verified_classes().empty() && state == "PARTIAL" && c.reason_codes_size() == 1 &&
			        c.reason_codes(0) == "communication_progress_unknown" && c.evidence_refs_size() >= 2;
			for (const auto* activity : {"compute", "copy", "communication"}) {
				const bool verified =
				        state != "CONFLICT" &&
				        (std::ranges::find(c.verified_classes(), activity) !=
				                 c.verified_classes().end() ||
				         (progress_only && std::string_view(activity) != "communication"));
				coverage.Add({{"activity_class", activity}, {"state", verified ? "VERIFIED" : state}})
				        .Increment();
			}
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
