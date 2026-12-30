#include "analysis/probe_shadow.h"

#include <algorithm>
#include <cmath>
#include <map>
#include <set>
#include <string_view>
#include <tuple>

#include "analysis/probe_catalog.h"
#include "analysis/probe_cost.h"
#include "core/causality/facts.h"

namespace etrace::causality {
namespace {
using probe_catalog::Catalog;
using probe_catalog::Choices;
using Source = v1::SourceCapability;
using Actions = std::map<std::string_view, ShadowAction*>;
constexpr size_t kMaxClosures = 32, kMaxPairs = 496, kMaxSources = 8;
constexpr uint32_t kEventLimit = 1000;
constexpr uint64_t kCatalogTtlNs = 30000000000;

struct Proof {
	unsigned weight = 1;
	std::set<std::string_view> required;
};

struct Evidence {
	std::map<std::string_view, Proof> proofs;
	std::set<std::string_view> gaps, blocked;
};

bool lock_gap(std::string_view gap) {
	return gap == "missing_mutex_release" || gap == "missing_rwlock_release" || gap == "missing_spin_release" ||
	       gap == "missing_lock_release" || gap == "missing_lock_acquire" || gap == "unverified_resource_lifetime";
}

bool online(const v1::EvidenceGap& gap, const v1::Event& inventory) {
	const auto& code = gap.code();
	if (gap.recoverability() == "requires_correction" || gap.recoverability() == "requery_within_retention" ||
	    code.find("clock") != std::string::npos || code.find("unsupported") != std::string::npos ||
	    code.find("conflict") != std::string::npos || code == "missing_protocol_progress")
		return false;
	if (!gap.scope().scope().empty() && gap.scope().scope() != inventory.host_id())
		return false;
	return gap.required_providers().empty() ||
	       std::ranges::find(gap.required_providers(), inventory.provider()) != gap.required_providers().end();
}

Evidence evidence_for(const v1::Diagnosis& diagnosis, const v1::Event& inventory, const v1::Event& target) {
	Evidence evidence;
	auto partial_lock = [](const auto& resource) { return resource.kind() == "lock" && !stable(resource); };
	const bool needs_lifetime = std::ranges::any_of(target.resources(), partial_lock) ||
	                            std::ranges::any_of(target.wait().prerequisites(), partial_lock);
	for (const auto& gap : diagnosis.evidence_gaps()) {
		const auto& code = gap.code();
		const auto& claim = gap.affected_claim();
		evidence.gaps.insert(code);
		if (!online(gap, inventory))
			evidence.blocked.insert(code);
		const bool category =
		        claim.empty() || claim == "critical_path" || claim == "downstream_impact" || claim == "display";
		std::string_view proof_id = category ? std::string_view(code) : std::string_view(claim);
		if (category && lock_gap(code))
			proof_id = "lock_handoff";
		auto& proof = evidence.proofs[proof_id];
		proof.weight = std::max(proof.weight, claim == "critical_path"       ? 4u
		                                      : claim == "downstream_impact" ? 2u
		                                                                     : 1u);
		proof.required.insert(code);
		if (needs_lifetime && lock_gap(code)) {
			proof.required.insert("unverified_resource_lifetime");
			evidence.gaps.insert("unverified_resource_lifetime");
		}
	}
	// A family-specific release is the missing release, not an additional independent observation.
	if (auto it = evidence.proofs.find("lock_handoff"); it != evidence.proofs.end()) {
		for (auto gap : {"missing_mutex_release", "missing_rwlock_release", "missing_spin_release"})
			if (it->second.required.contains(gap)) {
				it->second.required.erase("missing_lock_release");
				evidence.gaps.erase("missing_lock_release");
			}
	}
	return evidence;
}

double critical_value(size_t comparisons) {
	if (comparisons <= 1)
		return 1.645;
	// Reserve equal one-sided error for all marginal estimates before selecting an alternative.
	double lo = 1.645, hi = 5;
	for (unsigned i = 0; i < 48; ++i) {
		const auto z = (lo + hi) / 2;
		if (std::erfc(z / std::sqrt(2.0)) / 2 > 0.05 / comparisons)
			lo = z;
		else
			hi = z;
	}
	return hi;
}

double wilson(uint32_t attempts, uint32_t resolved, double z) {
	if (!resolved)
		return 0;
	const double n = attempts, p = resolved / n, correction = z * z / n;
	return std::clamp((p + correction / 2 - z * std::sqrt((p * (1 - p) + correction / 4) / n)) / (1 + correction),
	                  0.0, 1.0);
}

double utility(const Evidence& evidence, const Choices& selected, const Actions& actions) {
	std::map<std::string_view, double> lower;
	for (const auto& [name, source] : selected) {
		if (source->active())
			continue;
		const auto& action = *actions.at(name);
		if (action.lower_bound)
			lower[action.gap] = std::max(lower[action.gap], *action.lower_bound);
	}
	double value = 0;
	for (const auto& [_, proof] : evidence.proofs) {
		double intersection = 1;
		for (auto gap : proof.required)
			intersection -= 1 - lower[gap];
		value += proof.weight * std::max(intersection, 0.0);
	}
	return value;
}

bool same_instance(const v1::Event& target, const v1::Event& inventory) {
	if (target.job_id() != inventory.job_id() || target.host_id() != inventory.host_id() ||
	    target.policy_epoch() != inventory.policy_epoch() ||
	    (inventory.has_execution_scope() && !same_process(target.execution_scope(), inventory.execution_scope())))
		return false;
	if (inventory.provider() != target.provider() &&
	    !(inventory.provider() == "etrace-linux" && target.provider() == "etrace.offcpu"))
		return false;
	const auto& id = target.id().source_instance();
	const auto suffix = target.provider() == "etrace.offcpu" ? std::string_view("offcpu")
	                                                         : std::string_view(target.probe_source());
	if (!suffix.empty() && id.ends_with(suffix)) {
		auto prefix = id.substr(0, id.size() - suffix.size());
		if (!prefix.empty() && inventory.id().source_instance() != prefix + "capabilities")
			return false;
	}
	return true;
}

const v1::Event* inventory_for(const v1::WindowInput& window, const v1::Diagnosis& d, const SolveBudget& budget,
                               const v1::Event*& target, ProbeShadow& out) {
	out.status = "scope_mismatch";
	if (window.tenant().empty() || window.tenant() != d.tenant() || window.job_id() != d.job_id() ||
	    key(window.target()) != key(d.target()) || window.revision() != d.graph_revision() ||
	    (d.has_manifest() && d.manifest().coverage_digest() != window.manifest().coverage_digest()))
		return nullptr;
	for (const auto& event : window.events()) {
		if (budget.interrupted())
			return nullptr;
		if (key(event.id()) != key(window.target()))
			continue;
		if (target || !valid(event) || event.job_id() != window.job_id())
			return nullptr;
		target = &event;
	}
	if (!target)
		return nullptr;
	out.status = "missing_catalog";
	const v1::Event* latest = nullptr;
	bool ambiguous = false;
	for (const auto& event : window.events()) {
		if (budget.interrupted())
			return nullptr;
		if (!event.has_capabilities() || !same_instance(*target, event))
			continue;
		if (event.capabilities().sources_size() > static_cast<int>(kMaxClosures)) {
			out.planner_truncated = true;
			out.status = "catalog_limit";
			return nullptr;
		}
		if (!valid(event) || !time_range(event.stamp())) {
			out.status = "invalid_catalog";
			return nullptr;
		}
		if (!latest || event.stamp().normalized_ns() > latest->stamp().normalized_ns()) {
			latest = &event;
			ambiguous = false;
		} else if (event.stamp().normalized_ns() == latest->stamp().normalized_ns()) {
			ambiguous = true;
		}
	}
	if (!latest)
		return nullptr;
	const auto when = *time_range(latest->stamp());
	const auto cutoff = std::max(window.manifest().cutoff_ns(), window.end_ns());
	if (ambiguous || when.latest > window.end_ns() || when.earliest < window.begin_ns() ||
	    distance(when.earliest, cutoff) >= kCatalogTtlNs) {
		out.status = ambiguous ? "ambiguous_catalog" : "expired_catalog";
		return nullptr;
	}
	const auto& caps = latest->capabilities();
	const auto& policy = caps.telemetry().policy_state();
	if (!policy.empty() && policy != "BASELINE" && policy != "TRIGGERED") {
		out.status = "policy_unavailable";
		return nullptr;
	}
	if (caps.has_profile() &&
	    (caps.profile().workload() != target->workload_class() || target->workload_class() == "unclassified" ||
	     (!latest->workload_cohort().empty() && latest->workload_cohort() != target->workload_cohort()))) {
		out.status = "workload_mismatch";
		return nullptr;
	}
	if (!target->probe_version().empty() && !std::ranges::any_of(caps.sources(), [&](const auto& source) {
		    return source.name() == target->probe_source() && source.version() == target->probe_version();
	    })) {
		out.status = "source_version_mismatch";
		return nullptr;
	}
	return latest;
}

std::string_view rejection(const Source& source, const ProbeBudget& budget) {
	if (!source.has_authorized())
		return "missing_authority";
	if (!source.authorized())
		return "permission_denied";
	if (!source.unavailable_reason().empty() || (!source.active() && !source.configurable()))
		return "unavailable";
	if (source.version().empty())
		return "missing_source_version";
	if (!source.active() && !source.estimated_events_per_second())
		return "missing_event_cost";
	if (!source.active() && (!budget.valid() || !budget.measured()))
		return "missing_cost_profile";
	if (!source.active() && !budget.estimate(source))
		return "missing_versioned_cost";
	return {};
}

struct Option {
	std::vector<const Source*> enable;
	ShadowAction* action;
};

std::vector<Option> options_for(const Catalog& catalog, const Evidence& evidence, const ProbeBudget& budget,
                                Actions& actions, ProbeShadow& out) {
	std::vector<Option> options;
	out.actions.reserve(catalog.size());
	size_t comparisons = 0;
	for (const auto& [name, source] : catalog) {
		auto& action = out.actions.emplace_back();
		actions.emplace(name, &action);
		action.source = name;
		action.version = source->version();
		action.prerequisites.assign(source->prerequisites().begin(), source->prerequisites().end());
		const auto* estimate = budget.valid() ? budget.estimate(*source) : nullptr;
		if (estimate)
			action.cost = estimate->cost();
		action.reason = rejection(*source, budget);
		if (!action.reason.empty())
			continue;
		if (source->active()) {
			action.reason = "already_active";
			continue;
		}
		Choices closure;
		std::set<std::string_view> visiting;
		Option option{.action = &action};
		if (!probe_catalog::closure(catalog, *source, closure, visiting, option.enable) ||
		    std::ranges::any_of(closure,
		                        [&](const auto& entry) { return !rejection(*entry.second, budget).empty(); })) {
			action.reason = "unavailable_dependency";
			continue;
		}
		action.gap = estimate->gap();
		if (!evidence.gaps.contains(action.gap) || !probe_catalog::resolves(*source, action.gap) ||
		    std::ranges::find(source->resolves(), action.gap) == source->resolves().end()) {
			action.reason = "no_matching_gap";
			continue;
		}
		if (evidence.blocked.contains(action.gap)) {
			action.reason = "cannot_recover_online";
			continue;
		}
		action.attempts = estimate->attempts();
		action.resolved = estimate->resolved();
		action.cold = action.attempts < 30;
		if (action.cold) {
			action.reason = "cold_advisory";
			continue;
		}
		++comparisons;
		options.push_back(std::move(option));
	}
	const auto z = critical_value(comparisons);
	for (auto& option : options) {
		auto& action = *option.action;
		action.lower_bound = wilson(action.attempts, action.resolved, z);
	}
	return options;
}

struct Selection {
	Choices sources;
	ProbeBudget budget;
	uint32_t rate = 0;
	double utility = 0;
};

struct Candidate {
	Selection next;
	std::vector<std::string_view> added;
	double cost = 0, score = 0;
};

bool better(const Candidate& a, const Candidate& b) {
	if (a.score != b.score)
		return a.score > b.score;
	if (a.added.size() != b.added.size())
		return a.added.size() < b.added.size();
	return std::tie(a.cost, a.added) < std::tie(b.cost, b.added);
}

void choose(const Evidence& evidence, const Actions& actions, const std::vector<Option>& options, Selection selection,
            const SolveBudget& budget, ProbeShadow& out) {
	for (;;) {
		std::optional<Candidate> best;
		auto evaluate = [&](const Option& first, const Option* second) -> std::string_view {
			Candidate candidate{.next = selection};
			auto& next = candidate.next;
			for (const auto* option : {&first, second}) {
				if (!option)
					continue;
				for (const auto* source : option->enable) {
					if (!next.sources.emplace(source->name(), source).second)
						continue;
					if (candidate.added.size() + out.selected_sources.size() >= kMaxSources)
						return "source_limit";
					if (source->estimated_events_per_second() > kEventLimit - next.rate ||
					    !next.budget.charge(*source))
						return "budget_exceeded";
					next.rate += source->estimated_events_per_second();
					candidate.added.push_back(source->name());
				}
			}
			if (!probe_catalog::compatible(next.sources))
				return "mutually_exclusive";
			next.utility = utility(evidence, next.sources, actions);
			if (next.utility <= selection.utility)
				return "no_incremental_proof";
			candidate.cost = std::max(
			        next.budget.bottleneck_delta(selection.budget),
			        static_cast<double>(next.rate - selection.rate) / (kEventLimit - selection.rate));
			candidate.score = (next.utility - selection.utility) / std::max(candidate.cost, 1e-12);
			if (!second)
				first.action->score = candidate.score;
			if (!best || better(candidate, *best))
				best = std::move(candidate);
			return "lower_score";
		};
		size_t pairs = 0;
		for (size_t i = 0; i < options.size(); ++i) {
			if (budget.interrupted())
				return;
			const auto& a = options[i];
			if (a.action->selected)
				continue;
			a.action->score.reset();
			a.action->reason = evaluate(a, nullptr);
			for (size_t j = i + 1; j < options.size(); ++j) {
				if (options[j].action->selected)
					continue;
				if (++pairs > kMaxPairs) {
					out.planner_truncated = true;
					break;
				}
				evaluate(a, &options[j]);
			}
		}
		if (!best)
			break;
		selection = std::move(best->next);
		for (auto name : best->added) {
			auto& action = *actions.at(name);
			action.reason = action.lower_bound ? "selected" : "shared_prerequisite";
			action.selected = true;
			action.score = best->score;
			out.selected_sources.emplace_back(name);
		}
	}
	out.estimated_events_per_second = selection.rate;
	out.utility = selection.utility;
	if (selection.budget.measured() && selection.budget.valid())
		out.incremental_cost = selection.budget.total();
	auto missing = evidence.gaps;
	for (const auto& action : out.actions)
		if (action.selected && action.lower_bound && *action.lower_bound > 0)
			missing.erase(action.gap);
	out.unresolved.assign(missing.begin(), missing.end());
}
}  // namespace

std::optional<ProbeShadow> shadow_probes(const v1::WindowInput& window, const v1::Diagnosis& diagnosis,
                                         const SolveBudget& budget) {
	if (diagnosis.evidence_gaps().empty())
		return {};
	auto stopped = [&] {
		return ProbeShadow{.status = budget.stop.stop_requested() ? "cancelled" : "deadline_exceeded",
		                   .planner_truncated = true};
	};
	if (budget.interrupted())
		return stopped();
	if (!window.has_manifest() || !window.has_solver_policy())
		return ProbeShadow{.status = "unsealed_input"};
	ProbeShadow out;
	if (diagnosis.evidence_gaps_size() > 64 || diagnosis.truncated() || window.truncated() ||
	    static_cast<size_t>(window.events_size()) > budget.max_events ||
	    std::ranges::any_of(diagnosis.evidence_gaps(), [](const auto& gap) {
		    return gap.code().empty() || gap.code().size() > 128 || gap.affected_claim().size() > 128;
	    })) {
		out.planner_truncated = true;
		out.status = "incomplete_evidence";
		return out;
	}
	for (const auto& gap : diagnosis.evidence_gaps())
		out.unresolved.push_back(gap.code());
	const v1::Event* target = nullptr;
	const auto* inventory = inventory_for(window, diagnosis, budget, target, out);
	if (budget.interrupted())
		return stopped();
	if (!inventory)
		return out;
	const auto& caps = inventory->capabilities();
	Catalog catalog;
	Selection selection{.budget = ProbeBudget(caps)};
	for (const auto& source : caps.sources()) {
		if (!catalog.emplace(source.name(), &source).second ||
		    std::ranges::any_of(source.prerequisites(),
		                        [](const auto& name) { return name.empty() || name.size() > 64; })) {
			out.status = "invalid_catalog";
			return out;
		}
		if (source.active())
			selection.sources.emplace(source.name(), &source);
	}
	if (!probe_catalog::compatible(selection.sources)) {
		out.status = "conflicting_active_sources";
		return out;
	}
	auto evidence = evidence_for(diagnosis, *inventory, *target);
	Actions actions;
	auto options = options_for(catalog, evidence, selection.budget, actions, out);
	choose(evidence, actions, options, std::move(selection), budget, out);
	if (budget.interrupted())
		return stopped();
	out.status = out.selected_sources.empty() ? "advisory_only" : "shadow_ranked";
	return out;
}
}  // namespace etrace::causality
