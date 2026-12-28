#include "causality/solver_policy.h"
#include <algorithm>
#include <set>
#include <tuple>
#include "causality/manifest.h"

namespace etrace::causality {
namespace {
constexpr char kAlgorithm[] = "graph-v3";
}
void pin_solver_policy(v1::WindowInput& input, const SolveBudget& b) {
	auto& p = *input.mutable_solver_policy();
	p.Clear();
	p.set_rule_version(kExecutionRules);
	p.set_algorithm_version(kAlgorithm);
	p.set_max_events(b.max_events);
	p.set_max_edges(b.max_edges);
	p.set_max_input_bytes(b.max_input_bytes);
	p.set_max_result_bytes(b.max_result_bytes);
	p.set_max_branches(b.max_branches);
	p.set_max_ranked_causes(b.max_ranked_causes);
	if (b.reference_baseline_ns)
		p.set_reference_baseline_ns(*b.reference_baseline_ns);
	p.set_reference_model(b.reference_model);
	for (const auto& digest : b.trusted_memberships)
		p.add_trusted_memberships(digest);
	std::sort(p.mutable_trusted_memberships()->begin(), p.mutable_trusted_memberships()->end());
	for (const auto& d : b.device_sources) {
		if (d.job != input.job_id())
			continue;
		auto* item = p.add_devices();
		item->set_host(d.host);
		item->set_device(d.device);
		item->set_generation(d.generation);
		item->set_source(d.source);
		item->set_epoch(d.epoch);
		item->set_attestor(d.attestor);
		item->set_physical_device(d.physical_device);
		item->set_physical_generation(d.physical_generation);
		item->set_sharing(d.sharing);
		item->set_heartbeat_ttl_ns(d.heartbeat_ttl_ns);
		for (auto id : d.contexts)
			item->add_contexts(id);
	}
	std::sort(p.mutable_devices()->begin(), p.mutable_devices()->end(), [](const auto& lhs, const auto& rhs) {
		return std::tie(lhs.host(), lhs.device(), lhs.source()) <
		       std::tie(rhs.host(), rhs.device(), rhs.source());
	});
}
bool restore_solver_policy(const v1::WindowInput& input, SolveBudget& budget) {
	if (!verify_manifest(input))
		return false;
	if (!input.has_solver_policy())
		return true;
	const auto& p = input.solver_policy();
	if (p.rule_version() != kExecutionRules || p.algorithm_version() != kAlgorithm || !p.max_events() ||
	    p.max_events() > budget.max_events || !p.max_edges() || p.max_edges() > budget.max_edges ||
	    !p.max_input_bytes() || p.max_input_bytes() > budget.max_input_bytes || !p.max_result_bytes() ||
	    p.max_result_bytes() > budget.max_result_bytes || !p.max_branches() ||
	    p.max_branches() > budget.max_branches || !p.max_ranked_causes() ||
	    p.max_ranked_causes() > budget.max_ranked_causes || p.reference_model().size() > 128 ||
	    p.devices_size() > 256 || p.previous_unproductive_rounds() > 2 || p.previous_gaps_size() > 64 ||
	    std::ranges::any_of(p.previous_gaps(), [](const auto& gap) { return gap.empty() || gap.size() > 128; }))
		return false;
	auto b = budget;
	b.max_events = p.max_events();
	b.max_edges = p.max_edges();
	b.max_input_bytes = p.max_input_bytes();
	b.max_result_bytes = p.max_result_bytes();
	b.max_branches = p.max_branches();
	b.max_ranked_causes = p.max_ranked_causes();
	b.reference_baseline_ns.reset();
	if (p.has_reference_baseline_ns())
		b.reference_baseline_ns = p.reference_baseline_ns();
	b.reference_model = p.reference_model();
	b.device_sources.clear();
	if (p.trusted_memberships_size() > 256 || std::ranges::any_of(p.trusted_memberships(), [](const auto& digest) {
		    return digest.size() != 64 || digest.find_first_not_of("0123456789abcdef") != std::string::npos;
	    }))
		return false;
	b.trusted_memberships.assign(p.trusted_memberships().begin(), p.trusted_memberships().end());
	std::set<std::pair<std::string_view, std::string_view>> seen;
	for (const auto& d : p.devices()) {
		if (!d.generation() || !d.epoch() || d.source() == d.attestor() ||
		    d.physical_device().empty() != (d.physical_generation() == 0) || d.physical_device().size() > 256 ||
		    !seen.emplace(d.host(), d.source()).second || d.contexts_size() > 256 ||
		    (!d.sharing().empty() &&
		     (d.contexts().empty() || (d.sharing() != "mps" && d.sharing() != "shared"))))
			return false;
		for (auto* field : {&d.host(), &d.device(), &d.source(), &d.attestor()})
			if (field->empty() || field->size() > 256)
				return false;
		b.device_sources.push_back({input.job_id(),
		                            d.host(),
		                            d.device(),
		                            d.generation(),
		                            d.source(),
		                            d.epoch(),
		                            d.attestor(),
		                            d.physical_device(),
		                            d.physical_generation(),
		                            d.sharing(),
		                            {d.contexts().begin(), d.contexts().end()},
		                            d.heartbeat_ttl_ns()});
	}
	budget = std::move(b);
	return true;
}
}  // namespace etrace::causality
