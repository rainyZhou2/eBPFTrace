#include "causality/solver_policy.h"
#include <algorithm>
#include <map>
#include <set>
#include <tuple>
#include "causality/manifest.h"
#include "causality/partition/collective_reduction.h"

namespace etrace::causality {
std::string_view device_source_error(std::span<const DeviceSource> registrations) {
	std::set<std::pair<std::string, std::string>> sources;
	std::map<std::tuple<std::string, std::string, std::string>, const DeviceSource*> devices;
	if (registrations.size() > kDeviceSourceLimit)
		return "too many device coverage sources";
	for (const auto& d : registrations) {
		for (const auto* field : {&d.job, &d.host, &d.device, &d.source, &d.attestor})
			if (field->empty() || field->size() > 256)
				return "invalid device coverage binding";
		if (!d.heartbeat_ttl_ns || d.heartbeat_ttl_ns > INT64_MAX ||
		    ((d.owner_begin_ns || d.owner_end_ns) && (!d.owner_begin_ns || d.owner_end_ns <= d.owner_begin_ns ||
		                                              d.owner_end_ns > INT64_MAX || d.sharing.empty())) ||
		    !d.epoch || !d.generation || d.source == d.attestor || d.physical_device.size() > 256 ||
		    d.physical_device.empty() != (d.physical_generation == 0) || d.device == d.physical_device ||
		    !sources.emplace(d.job, d.source).second || !sources.emplace(d.job, d.attestor).second ||
		    (!d.sharing.empty() && (d.contexts.empty() || (d.sharing != "mps" && d.sharing != "shared"))) ||
		    d.contexts.size() > 256 || std::ranges::find(d.contexts, 0u) != d.contexts.end() ||
		    std::set<uint32_t>(d.contexts.begin(), d.contexts.end()).size() != d.contexts.size())
			return "invalid or duplicate device coverage source";
		auto [it, added] = devices.emplace(std::make_tuple(d.job, d.host, d.device), &d);
		const auto& prev = *it->second;
		if (!added &&
		    (d.sharing.empty() || bool(d.owner_begin_ns) != bool(prev.owner_begin_ns) ||
		     prev.sharing != d.sharing || prev.generation != d.generation ||
		     prev.physical_generation != d.physical_generation || prev.physical_device != d.physical_device))
			return "incompatible device coverage sources";
	}
	return {};
}

void pin_solver_policy(v1::WindowInput& input, const SolveBudget& b) {
	auto& p = *input.mutable_solver_policy();
	p.Clear();
	p.set_rule_version(kExecutionRules);
	p.set_algorithm_version(kSolverAlgorithm);
	p.set_max_events(b.max_events);
	p.set_max_edges(b.max_edges);
	p.set_max_input_bytes(b.max_input_bytes);
	p.set_max_result_bytes(b.max_result_bytes);
	p.set_max_branches(b.max_branches);
	p.set_max_ranked_causes(b.max_ranked_causes);
	// Preserve the wire fingerprint of windows using the original solver defaults.
	if (b.max_candidate_scans != SolveBudget{}.max_candidate_scans)
		p.set_max_candidate_scans(b.max_candidate_scans);
	if (b.witness_limit() != b.max_result_bytes / 4)
		p.set_max_witness_bytes(b.witness_limit());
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
		item->set_owner_begin_ns(d.owner_begin_ns);
		item->set_owner_end_ns(d.owner_end_ns);
		for (auto id : d.contexts)
			item->add_contexts(id);
	}
	std::sort(p.mutable_devices()->begin(), p.mutable_devices()->end(), [](const auto& lhs, const auto& rhs) {
		return std::tie(lhs.host(), lhs.device(), lhs.source()) <
		       std::tie(rhs.host(), rhs.device(), rhs.source());
	});
}
bool supported_archive_policy(const v1::WindowInput& input) {
	const auto& p = input.solver_policy();
	if (p.rule_version() != kExecutionRules)
		return false;
	if (p.algorithm_version() == kSolverAlgorithm)
		return true;
	// V5 reinterprets collective completions and CUDA external correlations.
	const auto affected = [](const v1::Event& event) {
		return event.has_collective() ||
		       std::ranges::any_of(event.resources(), [](const auto& id) { return id.kind() == "cuda_external"; }) ||
		       std::ranges::any_of(event.dependencies(), [](const auto& dep) {
			       return dep.relation() == v1::EXECUTION_ORDER && dep.resource().kind() == "cuda_external";
		       });
	};
	return p.algorithm_version() == "graph-v4" && input.has_manifest() &&
	       std::ranges::none_of(input.events(), affected) &&
	       std::ranges::none_of(input.lifecycle_context(), affected) &&
	       std::ranges::none_of(input.sequence_context(), affected);
}

namespace {
enum class Reader { current, archive };

bool restore(const v1::WindowInput& input, SolveBudget& budget, Reader reader) {
	if (!verify_manifest(input))
		return false;
	if (!input.has_solver_policy())
		return true;
	const auto& p = input.solver_policy();
	const auto count = static_cast<size_t>(p.devices_size());
	const bool paged = count > kDeviceSourceLimit;
	if (paged && (!input.has_manifest() || count > partition::max_shards * kDeviceSourceLimit ||
	              count > p.max_events() || p.ByteSizeLong() > p.max_input_bytes()))
		return false;
	if ((reader == Reader::current && p.algorithm_version() != kSolverAlgorithm) ||
	    !supported_archive_policy(input) || !p.max_events() ||
	    p.max_events() > budget.max_events || !p.max_edges() || p.max_edges() > budget.max_edges ||
	    !p.max_input_bytes() || p.max_input_bytes() > budget.max_input_bytes || !p.max_result_bytes() ||
	    p.max_result_bytes() > budget.max_result_bytes || !p.max_branches() ||
	    p.max_branches() > budget.max_branches || !p.max_ranked_causes() ||
	    p.max_candidate_scans() > budget.max_candidate_scans ||
	    p.max_witness_bytes() > std::min<uint64_t>(budget.max_witness_bytes, p.max_result_bytes() / 4) ||
	    p.max_ranked_causes() > budget.max_ranked_causes || p.reference_model().size() > 128 ||
	    p.probe_rotation_seed().size() > 128 || p.previous_unproductive_rounds() > 2 ||
	    p.previous_gaps_size() > 64 ||
	    std::ranges::any_of(p.previous_gaps(), [](const auto& gap) { return gap.empty() || gap.size() > 128; }))
		return false;
	auto b = budget;
	b.max_events = p.max_events();
	b.max_edges = p.max_edges();
	b.max_input_bytes = p.max_input_bytes();
	b.max_result_bytes = p.max_result_bytes();
	b.max_branches = p.max_branches();
	b.max_ranked_causes = p.max_ranked_causes();
	if (p.has_max_candidate_scans())
		b.max_candidate_scans = p.max_candidate_scans();
	if (p.has_max_witness_bytes())
		b.max_witness_bytes = p.max_witness_bytes();
	b.reference_baseline_ns.reset();
	if (p.has_reference_baseline_ns())
		b.reference_baseline_ns = p.reference_baseline_ns();
	b.reference_model = p.reference_model();
	b.device_sources.clear();
	if (static_cast<size_t>(p.trusted_memberships_size()) > kTrustedMembershipLimit ||
	    std::ranges::any_of(p.trusted_memberships(), [](const auto& digest) {
		    return digest.size() != 64 || digest.find_first_not_of("0123456789abcdef") != std::string::npos;
	    }))
		return false;
	b.trusted_memberships.assign(p.trusted_memberships().begin(), p.trusted_memberships().end());
	for (const auto& d : p.devices()) {
		if (d.contexts_size() > 256 || ((d.owner_begin_ns() || d.owner_end_ns()) && !d.heartbeat_ttl_ns()))
			return false;
		b.device_sources.push_back(
		        {input.job_id(),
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
		         d.heartbeat_ttl_ns() ? d.heartbeat_ttl_ns() : DeviceSource::default_heartbeat_ttl_ns,
		         d.owner_begin_ns(),
		         d.owner_end_ns()});
	}
	if (paged) {
		if (partition::partition_inventory(b.device_sources, b).status != partition::Status::ok)
			return false;
	} else if (!device_source_error(b.device_sources).empty())
		return false;
	budget = std::move(b);
	return true;
}
}  // namespace

bool restore_solver_policy(const v1::WindowInput& input, SolveBudget& budget) {
	return restore(input, budget, Reader::current);
}

bool restore_archive_policy(const v1::WindowInput& input, SolveBudget& budget) {
	return restore(input, budget, Reader::archive);
}
}  // namespace etrace::causality
