#pragma once
#include "causality/partition/shard.h"
#include "graph_worker/publication.h"
#include "graph_worker/worker.h"

namespace etrace::causality {

class ShardWork {
public:
	ShardWork(Repository&, LeaseCoordinator&, std::string_view tenant, const Job&, const WorkerOptions&,
	          const log::Logger&);
	Publication discover() const;
	void assist(SolveBudget budget) const;
	std::optional<v1::WindowInput> large_window(const SolveBudget&, const Publication&, ShardReceipt&,
	                                            const Publication& previous = {}) const;
	bool large_plan(const Publication&) const;
	Path evaluate(const std::vector<DagNode>&, size_t target, std::span<const size_t> owners, const SolveBudget&,
	              partition::Trial&, const std::string& snapshot, ShardReceipt&) const;

private:
	void check(const SolveBudget&) const;
	void validate_window(const v2::PlanManifest&, const SolveBudget&) const;
	Publication build_leaf(const v2::PlanManifest&, const std::string&, size_t, const SolveBudget&) const;
	Publication claim(const std::string& key, const SolveBudget& budget,
	                  const std::function<std::string()>& compute) const;
	Publication process(const v2::PlanManifest&, const std::string& digest, size_t index, const SolveBudget&) const;
	Repository& repo_;
	LeaseCoordinator& coordinator_;
	std::string tenant_;
	const Job& job_;
	const WorkerOptions& opts_;
	const log::Logger& log_;
	std::string key_;
};
}  // namespace etrace::causality
