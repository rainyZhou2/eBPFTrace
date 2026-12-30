#include "toolkit/paged_facts.h"

#include <algorithm>
#include <map>
#include <set>
#include <tuple>

#include "causality/manifest.h"
#include "causality/partition/collective_reduction.h"
#include "causality/partition/execution.h"
#include "causality/partition/window_graph.h"
#include "causality/solver_policy.h"
#include "core/causality/facts.h"
#include "platform/digest.h"
#include "platform/hex.h"
#include "recorder/validate.h"
#include "toolkit/page_sort.h"
#include "toolkit/replay_service.h"
#include "toolkit/window_budget.h"

namespace etrace::toolkit {
namespace {
namespace f = causality::v1;
namespace partition = causality::partition;
using causality::key;
using causality::SolveBudget;
using recorder::pb::OfflinePages;

constexpr size_t segment = 256;
constexpr size_t index_cache_bytes = 256 << 10;

struct Page {
	uint64_t offset;
	std::string domain;
	f::EventId first, last;
};

struct Target {
	uint64_t duration;
	f::EventId id;
	size_t page;
	bool operator<(const Target& other) const {
		return duration == other.duration ? key(id) < key(other.id) : duration > other.duration;
	}
};

std::string root_digest(const OfflinePages& pages) {
	auto pinned = pages;
	pinned.clear_root_digest();
	pinned.clear_spilled_bytes();
	pinned.clear_read_bytes();
	pinned.clear_changed_rows();
	pinned.clear_reused_indices();
	return sha256_hex(pinned.SerializeAsString());
}

struct Group {
	partition::WindowGraph graph;
	std::vector<size_t> pages;
	bool indexed = true;
};

struct Boundary {
	using Ref = std::pair<std::string, uint64_t>;
	std::set<Ref> missing;
	size_t visits = 0;
	bool exhausted = false;

	bool touches(const Page& page) const {
		const auto first = missing.lower_bound(Ref(key(page.first)));
		return first != missing.end() && *first <= Ref(key(page.last));
	}

	std::vector<int> trace(const f::WindowInput& page, const SolveBudget& budget) {
		const auto& events = page.events();
		auto begin = missing.lower_bound(Ref(key(events.Get(0).id())));
		auto end = missing.upper_bound(Ref(key(events.Get(events.size() - 1).id())));
		std::vector<Ref> roots(begin, end);
		missing.erase(begin, end);
		std::vector<int> selected;
		std::vector<bool> seen(events.size());
		auto visit = [&](causality::EventKey ref) {
			const auto it =
			        std::ranges::lower_bound(events, ref, {}, [](const auto& e) { return key(e.id()); });
			if (it == events.end() || key(it->id()) != ref) {
				missing.emplace(ref);
				return;
			}
			const auto index = it - events.begin();
			if (!seen[index]) {
				selected.push_back(index);
				seen[index] = true;
			}
		};
		for (const auto& root : roots)
			visit(root);
		for (size_t i = 0; i < selected.size(); ++i) {
			checkpoint(budget);
			for (const auto& dep : events.Get(selected[i]).dependencies()) {
				if (++visits > budget.max_edges) {
					exhausted = true;
					return selected;
				}
				for (auto* ref : {&dep.prerequisite(), &dep.via_gate()})
					if (causality::valid(*ref))
						visit(key(*ref));
			}
		}
		return selected;
	}
};

void describe_page(OfflinePages::Leaf& leaf, const f::WindowInput& page, const SolveBudget& budget) {
	bool known = true;
	int64_t begin = INT64_MAX, end = INT64_MIN;
	for (const auto& event : page.events()) {
		checkpoint(budget);
		if (window_context(event))
			leaf.set_context_rows(leaf.context_rows() + 1);
		for (const auto* stamp : {&event.stamp(), causality::end(event)}) {
			if (!stamp)
				continue;
			auto at = causality::time_range(*stamp);
			if (!at) {
				known = false;
				break;
			}
			begin = std::min(begin, at->earliest);
			end = std::max(end, at->latest);
		}
	}
	if (known) {
		leaf.set_begin_ns(begin);
		leaf.set_end_ns(end);
	}
}

}  // namespace

void strip_page_indices(recorder::pb::OfflinePages& pages) {
	for (auto& leaf : *pages.mutable_leaves())
		leaf.clear_source_index();
}

struct PagedFacts::Impl {
	std::string tenant, job;
	SolveBudget budget;
	partition::InventoryPages inventory;
	std::vector<causality::DeviceSource> devices;
	std::vector<std::string> memberships;
	bool limited_registry = false;
	PageSort spool;
	uint64_t duplicates = 0;
	uint64_t reserved = 0;
	std::vector<Page> pages;
	std::vector<Target> targets;
	f::WindowInput current;
	size_t bytes = 0, edges = 0;
	WindowBudget structure;
	std::string domain;
	OfflinePages manifest;
	std::optional<f::Diagnosis> folded;
	bool sealed = false;
	bool impact = false;
	bool impact_match = false;
	bool candidates_omitted = false;

	Impl(std::string tenant_id, std::string job_id, const SolveBudget& limits, std::string_view inventory_digest)
	    : tenant(std::move(tenant_id)), job(std::move(job_id)), spool(job, limits) {
		checkpoint(limits);
		if (tenant.empty() || job.empty() || tenant.size() > 256 || job.size() > 256 ||
		    (!inventory_digest.empty() && !is_lower_hex(inventory_digest, 64)))
			throw InvalidInput("invalid window scope");
		if (limits.device_sources.size() > partition::max_shards * causality::kDeviceSourceLimit ||
		    limits.trusted_memberships.size() > partition::max_shards * causality::kTrustedMembershipLimit)
			throw Limit("offline policy directory too large");
		budget = limits;
		if (budget.device_sources.size() > causality::kDeviceSourceLimit) {
			inventory = partition::partition_inventory(budget.device_sources, budget);
			checkpoint(budget);
			if (inventory.status == partition::Status::incomplete) {
				gap("device_registry_limit");
				limited_registry = true;
				budget.device_sources.clear();
			} else if (inventory.status != partition::Status::ok)
				throw InvalidInput("conflicting device registry");
			else
				manifest.set_device_pages(inventory.pages.size());
		}
		if (budget.trusted_memberships.size() > causality::kTrustedMembershipLimit) {
			auto& digests = budget.trusted_memberships;
			if (std::ranges::any_of(digests, [](const auto& digest) { return !is_lower_hex(digest, 64); }))
				throw InvalidInput("invalid membership digest");
			std::ranges::sort(digests);
			digests.erase(std::unique(digests.begin(), digests.end()), digests.end());
			manifest.set_indexed_memberships(digests.size());
		}
		f::WindowInput scope;
		scope.set_tenant(tenant);
		scope.set_job_id(job);
		causality::pin_solver_policy(scope, budget);
		manifest.set_algorithm(partition::window_algorithm);
		manifest.set_inventory_digest(std::string(inventory_digest));
		manifest.set_policy_digest(sha256_hex(scope.SerializeAsString()));
		if (manifest.device_pages())
			devices.swap(budget.device_sources);
		if (manifest.indexed_memberships())
			memberships.swap(budget.trusted_memberships);
	}

	SolveBudget local_policy(const std::vector<f::FactBatch>& batches, bool& incomplete) {
		auto policy = budget;
		incomplete = limited_registry;
		if (devices.empty() && memberships.empty())
			return policy;
		std::set<std::string_view> hosts, groups;
		for (const auto& batch : batches)
			for (const auto& event : batch.events()) {
				checkpoint(budget);
				hosts.emplace(event.host_id());
				if (event.has_group_membership())
					groups.emplace(event.group_membership().digest());
			}
		for (const auto& page : inventory.pages) {
			checkpoint(budget);
			for (auto i : page) {
				const auto& source = devices.at(i);
				if (source.job == job && hosts.contains(source.host))
					policy.device_sources.push_back(source);
			}
			if (policy.device_sources.size() > causality::kDeviceSourceLimit) {
				policy.device_sources.clear();
				gap("device_registry_limit");
				incomplete = true;
				break;
			}
		}
		for (auto digest : groups) {
			if (!std::ranges::binary_search(memberships, digest))
				continue;
			if (policy.trusted_memberships.size() == causality::kTrustedMembershipLimit) {
				policy.trusted_memberships.clear();
				gap("membership_registry_limit");
				incomplete = true;
				break;
			}
			policy.trusted_memberships.emplace_back(digest);
		}
		return policy;
	}

	void close_page(bool keep = false) {
		if (current.events().empty())
			return;
		if (pages.size() >= partition::max_shards)
			throw Limit("offline partition count limit");
		current.set_job_id(job);
		current.set_tenant(tenant);
		current.set_begin_ns(INT64_MIN);
		current.set_end_ns(INT64_MAX);
		auto raw = current.SerializeAsString();
		auto& leaf = *manifest.add_leaves();
		leaf.set_input_digest(sha256_hex(raw));
		leaf.set_rows(current.events_size());
		leaf.set_bytes(raw.size());
		leaf.set_dependencies(edges);
		leaf.set_domain_digest(sha256_hex(domain));
		describe_page(leaf, current, budget);
		pages.push_back({keep ? 0 : spool.write(raw), domain, current.events(0).id(),
		                 current.events(current.events_size() - 1).id()});
		if (!keep)
			current.Clear();
		bytes = edges = 0;
		structure.reset();
	}

	f::WindowInput load(size_t i) {
		checkpoint(budget);
		if (!current.events().empty())
			return current;
		const auto& leaf = manifest.leaves(static_cast<int>(i));
		const auto raw = spool.read(pages.at(i).offset, leaf.bytes());
		if (sha256_hex(raw) != leaf.input_digest())
			throw InvalidInput("offline page digest mismatch");
		f::WindowInput page;
		recorder::validation::parse(page, raw);
		return page;
	}

	void gap(const char* code) {
		if (std::ranges::find(manifest.gaps(), code) == manifest.gaps().end())
			manifest.add_gaps(code);
	}

	bool available(size_t i) {
		if (!current.events().empty() || manifest.leaves(i).bytes() <= spool.remaining() - reserved)
			return true;
		gap("partition_read_limit");
		return false;
	}

	void index(const OfflinePages& previous, std::map<std::string, Group>& groups);
	std::vector<f::FactBatch> select(Group& group, const Target& target, bool& partial, bool allow_fold);

	void append(f::Event& event, const f::EventId& explicit_id, const f::ImpactFilter* filter,
	            const Domain& classify) {
		const auto group = classify ? classify(event) : std::string{};
		const size_t count = event.dependencies_size(), size = event.ByteSizeLong() + 6;
		const size_t capacity = std::min<size_t>(32 << 20, budget.max_input_bytes);
		if (!budget.max_events || size + 1024 > capacity || count > budget.max_edges)
			throw Limit("indivisible event exceeds offline page budget");
		if (domain != group ||
		    static_cast<size_t>(current.events_size()) >= std::min<size_t>(budget.max_events, 50000) ||
		    bytes + size + 1024 > capacity || edges + count > budget.max_edges)
			close_page();
		if (!structure.admit(event)) {
			close_page();
			if (!structure.admit(event))
				throw Limit("indivisible event exceeds offline page structure budget");
		}
		domain = group;
		std::optional<uint64_t> duration;
		if (filter) {
			if (!impact_match && causality::valid(event)) {
				impact_match = causality::has_resource(event, filter->resource());
				if (targets.empty() || impact_match) {
					targets.clear();
					duration = 0;
				}
			}
		} else if (causality::valid(explicit_id)) {
			if (targets.empty() && key(event.id()) == key(explicit_id) && causality::valid(event))
				duration = 0;
		} else
			duration = target_duration(event);
		if (duration) {
			targets.push_back({*duration, event.id(), pages.size()});
			std::sort(targets.begin(), targets.end());
			if (targets.size() > 3) {
				candidates_omitted = true;
				targets.pop_back();
			}
		}
		event.Swap(current.add_events());
		manifest.set_unique_events(manifest.unique_events() + 1);
		bytes += size;
		edges += count;
	}
};

PagedFacts::PagedFacts(std::string tenant, std::string job, const SolveBudget& budget,
                       std::string_view inventory_digest)
    : impl_(std::make_unique<Impl>(std::move(tenant), std::move(job), budget, inventory_digest)) {}
PagedFacts::~PagedFacts() = default;

void PagedFacts::add(f::Event event, std::string wire_digest) {
	impl_->spool.add(std::move(event), std::move(wire_digest));
}

void PagedFacts::seal(const f::EventId& target, const f::ImpactFilter* impact, const Domain& domain,
                      const Observer& observe) {
	auto& state = *impl_;
	if (state.sealed || (target.ByteSizeLong() && (impact || !causality::valid(target))))
		throw InvalidInput("invalid page target or repeated seal");
	state.impact = impact != nullptr;
	state.duplicates = state.spool.merge([&](f::Event& event) {
		if (observe)
			observe(event.id());
		state.append(event, target, impact, domain);
	});
	state.close_page(state.pages.empty());
	state.manifest.set_spilled_bytes(state.spool.written());
	if (state.targets.empty() && (impact || causality::valid(target)))
		throw InvalidInput(impact ? "missing impact facts" : "target_not_observed");
	if (state.candidates_omitted && std::ranges::any_of(state.pages, [&](const auto& page) {
		    return page.domain != state.pages.front().domain;
	    }))
		state.gap("window_selection_limit");
	state.sealed = true;
}

uint64_t PagedFacts::duplicates() const {
	return impl_->duplicates;
}
const OfflinePages& PagedFacts::manifest() const {
	return impl_->manifest;
}
const std::optional<f::Diagnosis>& PagedFacts::folded() const {
	return impl_->folded;
}

void PagedFacts::Impl::index(const OfflinePages& previous, std::map<std::string, Group>& groups) {
	const bool compatible = !limited_registry && previous.algorithm() == manifest.algorithm() &&
	                        previous.inventory_digest() == manifest.inventory_digest() &&
	                        previous.policy_digest() == manifest.policy_digest() &&
	                        previous.leaves_size() <= static_cast<int>(partition::max_shards) &&
	                        previous.root_digest() == root_digest(previous);
	std::vector<const OfflinePages::Leaf*> prior(pages.size());
	for (size_t i = 0; i < pages.size(); ++i) {
		const auto& leaf = manifest.leaves(i);
		if (compatible && i < static_cast<size_t>(previous.leaves_size())) {
			const auto& old = previous.leaves(i);
			if (old.input_digest() == leaf.input_digest() && old.domain_digest() == leaf.domain_digest() &&
			    old.rows() == leaf.rows() && old.dependencies() == leaf.dependencies() &&
			    old.bytes() == leaf.bytes())
				prior[i] = &old;
		}
		if (!prior[i])
			manifest.set_changed_rows(manifest.changed_rows() + leaf.rows());
		auto group = groups.find(pages[i].domain);
		if (group != groups.end())
			group->second.pages.push_back(i);
	}
	const bool incremental = compatible && manifest.changed_rows() * 10 <= manifest.unique_events() * 3;
	size_t cache_bytes = index_cache_bytes;
	for (size_t i = 0; i < pages.size(); ++i) {
		checkpoint(budget);
		auto found = groups.find(pages[i].domain);
		if (found == groups.end() || found->second.pages.size() < 2 || !found->second.indexed)
			continue;
		auto& group = found->second;
		auto& leaf = *manifest.mutable_leaves(i);
		causality::v2::LeafGraph summary;
		const auto* old = prior[i];
		// Only source selection indices are reusable. Execution proof, ranks and gates use the new cut.
		const bool cached = incremental && old && !old->source_index().empty() &&
		                    old->source_index().size() <= cache_bytes &&
		                    sha256_hex(old->source_index()) == old->index_digest();
		if (cached) {
			recorder::validation::parse(summary, old->source_index());
			if (summary.shard() != i || summary.edges() > budget.max_edges || !summary.runs().empty() ||
			    !summary.evidence_digest().empty())
				throw InvalidInput("invalid prior source index");
			manifest.set_reused_indices(manifest.reused_indices() + 1);
		} else {
			if (!available(i)) {
				group.indexed = false;
				continue;
			}
			const auto input = load(i);
			try {
				summary = partition::index_leaf(input, i, segment, budget);
			} catch (const Error&) {
				checkpoint(budget);
				group.indexed = false;
				gap("partition_index_limit");
				continue;
			}
			if (!impact)
				partition::compress_runs(input, summary, budget);
			if (!summary.runs().empty())
				summary.set_evidence_digest(leaf.input_digest());
		}
		const auto encoded = summary.SerializeAsString();
		leaf.set_index_digest(sha256_hex(encoded));
		if (summary.runs().empty() && encoded.size() <= cache_bytes) {
			leaf.set_source_index(encoded);
			cache_bytes -= encoded.size();
		}
		if (!group.graph.append(summary, budget)) {
			checkpoint(budget);
			group.indexed = false;
			gap("partition_index_limit");
		}
	}
}

std::vector<f::FactBatch> PagedFacts::Impl::select(Group& group, const Target& target, bool& partial, bool allow_fold) {
	std::vector<f::FactBatch> batches(1);
	auto& batch = batches.front();
	auto& selection = *manifest.add_selections();
	selection.set_target_digest(sha256_hex(target.id.SerializeAsString()));
	selection.set_target_page(target.page);
	std::set<size_t> consulted;
	auto fetch = [&](size_t i) {
		if (consulted.insert(i).second)
			selection.add_consulted_pages(i);
		return load(i);
	};
	const auto release = [&] {
		if (current.events().empty())
			reserved -= manifest.leaves(target.page).bytes();
	};
	if (group.pages.size() == 1) {
		release();
		auto page = fetch(target.page);
		batch.mutable_events()->Swap(page.mutable_events());
		return batches;
	}
	auto& graph = group.graph;
	if (group.indexed && !impact) {
		const auto selected = graph.select(target.id.source_instance(), budget);
		if (!selected.empty()) {
			f::WindowInput projected;
			size_t selected_bytes = 0;
			bool complete = true;
			for (auto i : group.pages) {
				const auto first = std::ranges::lower_bound(selected, pages[i].first.source_instance());
				if (first == selected.end() || *first > pages[i].last.source_instance())
					continue;
				if (!available(i)) {
					complete = false;
					break;
				}
				auto page = fetch(i);
				for (auto& event : *page.mutable_events()) {
					checkpoint(budget);
					if (!std::ranges::binary_search(selected, event.id().source_instance()))
						continue;
					selected_bytes += event.ByteSizeLong() + 6;
					if (selected_bytes > budget.max_input_bytes ||
					    static_cast<size_t>(projected.events_size()) >= budget.max_events) {
						complete = false;
						break;
					}
					event.Swap(projected.add_events());
				}
				if (!complete)
					break;
			}
			if (complete && graph.verifies(projected, selected, segment)) {
				release();
				manifest.set_closed_selections(manifest.closed_selections() + 1);
				batch.mutable_events()->Swap(projected.mutable_events());
				return batches;
			}
			gap("partition_boundary_unverified");
		} else if (allow_fold) {
			const auto read = [&](const std::string& digest) {
				for (auto i : group.pages)
					if (manifest.leaves(i).input_digest() == digest)
						return available(i) ? fetch(i).SerializeAsString() : std::string{};
				throw InvalidInput("unknown partition evidence");
			};
			if (graph.expose(target.id, budget, read, spool.remaining() - reserved)) {
				f::WindowInput projected;
				projected.set_tenant(tenant);
				projected.set_job_id(job);
				projected.set_begin_ns(INT64_MIN);
				projected.set_end_ns(INT64_MAX);
				projected.set_revision(1);
				*projected.mutable_target() = target.id;
				folded = graph.fold(projected, budget);
				if (folded && folded->ByteSizeLong() > budget.witness_limit())
					folded.reset();
			}
		}
	}
	partial = true;
	selection.set_local_slice(true);
	gap("partition_local_slice");
	release();
	auto local = fetch(target.page);
	Boundary boundary;
	boundary.missing.emplace(key(target.id));
	if (boundary.trace(local, budget).empty())
		throw InvalidInput("target outside page");
	auto context = group.pages;
	std::erase(context, target.page);
	std::ranges::sort(context, [&](size_t left, size_t right) {
		const auto& a = manifest.leaves(left);
		const auto& b = manifest.leaves(right);
		return std::tuple{!a.has_begin_ns(), a.begin_ns(), left} <
		       std::tuple{!b.has_begin_ns(), b.begin_ns(), right};
	});
	size_t context_bytes = 0;
	while (!context.empty() && !boundary.exhausted) {
		auto next = std::ranges::find_if(context, [&](auto i) { return boundary.touches(pages[i]); });
		if (next == context.end())
			next = std::ranges::find_if(context, [&](auto i) { return manifest.leaves(i).context_rows(); });
		if (next == context.end() || !available(*next))
			break;
		const auto i = *next;
		context.erase(next);
		auto page = fetch(i);
		auto needed = boundary.trace(page, budget);
		std::vector<bool> selected(page.events_size());
		for (auto index : needed)
			selected[index] = true;
		for (int index = 0; index < page.events_size(); ++index)
			if (!selected[index] && window_context(page.events(index)))
				needed.push_back(index);
		for (auto index : needed) {
			checkpoint(budget);
			auto& event = *page.mutable_events(index);
			context_bytes += event.ByteSizeLong() + 6;
			if (context_bytes > budget.max_input_bytes ||
			    static_cast<size_t>(batch.events_size()) >= budget.max_events) {
				gap("partition_context_limit");
				break;
			}
			event.Swap(batch.add_events());
		}
		if (context_bytes > budget.max_input_bytes ||
		    static_cast<size_t>(batch.events_size()) >= budget.max_events)
			break;
	}
	if (boundary.exhausted)
		gap("partition_context_limit");
	if (!boundary.missing.empty())
		gap("partition_missing_prerequisite");
	for (auto i : group.pages)
		if (!consulted.contains(i))
			selection.add_omitted_pages(i);
	for (auto& event : *local.mutable_events())
		event.Swap(batch.add_events());
	return batches;
}

std::vector<f::WindowInput> PagedFacts::windows(bool truncated, const OfflinePages& previous) {
	auto& state = *impl_;
	if (!state.sealed || !state.manifest.root_digest().empty())
		throw InvalidInput("offline pages not sealed or already published");
	state.sealed = false;
	std::map<std::string, Group> groups;
	for (const auto& target : state.targets) {
		groups.try_emplace(state.pages.at(target.page).domain);
		if (state.current.events().empty())
			state.reserved += state.manifest.leaves(target.page).bytes();
	}
	if (state.reserved > state.spool.remaining())
		throw Limit("target pages exceed offline I/O budget");
	state.index(previous, groups);
	std::vector<f::WindowInput> output;
	for (const auto& target : state.targets) {
		bool partial = false;
		auto& group = groups.at(state.pages.at(target.page).domain);
		auto batches = state.select(group, target, partial,
		                            !truncated && state.targets.size() == 1 && state.devices.empty() &&
		                                    state.memberships.empty() && !state.limited_registry);
		bool incomplete = false;
		const auto policy = state.local_policy(batches, incomplete);
		auto windows = build_windows(batches, state.tenant, state.job, target.id,
		                             truncated || partial || incomplete, policy);
		auto& window = windows.at(0);
		if (partial) {
			window.set_targeted_slice(true);
			causality::seal_snapshot(window, window.input_cutoff_ns());
		}
		output.push_back(std::move(window));
	}
	state.manifest.set_read_bytes(state.spool.read_bytes());
	state.manifest.set_root_digest(root_digest(state.manifest));
	return output;
}
}  // namespace etrace::toolkit
