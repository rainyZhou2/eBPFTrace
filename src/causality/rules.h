#pragma once

#include <map>
#include <memory>
#include <vector>

#include "causality/window.h"
#include "core/causality/contracts.h"

namespace etrace::causality {

enum class LinuxObservation {
	none,
	block,
	retransmit,
	memory,
	interrupt,
	migration,
	futex,
	kernel_lock,
	io_uring,
	gpu_driver,
	gpu_uvm_fault,
};

uint64_t peer_copy_bytes(const v1::Event& event, bool sending);
LinuxObservation linux_observation(const v1::Event& event);
const v1::Identity* local_resource(const v1::Event& event, std::string_view kind);

class RuleRegistry {
public:
	void register_rule(std::unique_ptr<ICorrelationRule> rule);
	const ICorrelationRule* find(v1::Relation relation) const;
	std::vector<const ICorrelationRule*> all() const;

	// Generates resource-scoped candidate edges (OBSERVED/INFERRED) for an event
	// using indexed lookups without O(n^2) scans.
	void generate_candidates(const Window& window, const v1::Event& dependent, IEdgeSink& sink,
	                         size_t max_per_resource = 16) const;

private:
	std::map<v1::Relation, std::unique_ptr<ICorrelationRule>> rules_;
};

const RuleRegistry& default_rule_registry();

v1::DependencyEdge evaluate(const Window& window, const v1::Event& dependent, const v1::Dependency& binding);

}  // namespace etrace::causality
