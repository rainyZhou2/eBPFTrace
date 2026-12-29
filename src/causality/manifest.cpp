#include "causality/manifest.h"
#include <algorithm>
#include <set>
#include <tuple>
#include "core/causality/facts.h"
#include "platform/digest.h"

namespace etrace::causality {
namespace {
v1::SnapshotManifest manifest(const v1::WindowInput& input, int64_t cutoff) {
	v1::SnapshotManifest m;
	m.set_version(1);
	m.set_cutoff_ns(cutoff);
	m.set_rules(input.solver_policy().rule_version());
	m.set_model(input.solver_policy().algorithm_version());
	m.set_policy_digest(sha256_hex(input.solver_policy().SerializeAsString()));
	std::set<uint32_t> contracts;
	std::string clocks, coverage, topology, membership;
	if (input.has_stage_read())
		coverage = sha256_hex(input.stage_read().SerializeAsString());
	uint64_t count = 0;
	for (const auto* list : {&input.events(), &input.lifecycle_context(), &input.sequence_context()}) {
		for (const auto& event : *list) {
			++count;
			auto append = [&](std::string& group, const auto& message) {
				group += sha256_hex(message.SerializeAsString());
			};
			contracts.insert(event.contract_revision());
			append(clocks, event.id());
			append(clocks, event.stamp());
			if (end(event))
				append(clocks, *end(event));
			if (event.has_gap() || event.has_coverage_manifest() || event.has_device_stall() ||
			    event.activity().has_coverage_heartbeat() || event.has_capabilities())
				append(coverage, event);
			if (event.has_topology_binding())
				append(topology, event);
			if (event.has_group_membership() || event.has_batch_membership())
				append(membership, event);
		}
	}
	for (auto id : contracts)
		m.add_contracts(id);
	m.set_fact_count(count);
	m.set_clock_digest(sha256_hex(clocks));
	m.set_coverage_digest(sha256_hex(coverage));
	m.set_topology_digest(sha256_hex(topology));
	m.set_membership_digest(sha256_hex(membership));
	return m;
}
}  // namespace
void seal_snapshot(v1::WindowInput& input, int64_t cutoff) {
	for (auto* list : {input.mutable_events(), input.mutable_lifecycle_context(), input.mutable_sequence_context()})
		std::sort(list->begin(), list->end(), [](const auto& a, const auto& b) {
			if (key(a.id()) == key(b.id()))
				return a.SerializeAsString() < b.SerializeAsString();
			return key(a.id()) < key(b.id());
		});
	*input.mutable_manifest() = manifest(input, cutoff);
}
bool verify_manifest(const v1::WindowInput& input) {
	return !input.has_manifest() ||
	       (input.has_solver_policy() && input.manifest().cutoff_ns() >= input.input_cutoff_ns() &&
	        input.manifest().SerializeAsString() ==
	                manifest(input, input.manifest().cutoff_ns()).SerializeAsString());
}
}  // namespace etrace::causality
