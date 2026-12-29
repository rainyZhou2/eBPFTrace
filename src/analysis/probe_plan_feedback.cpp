#include "analysis/probe_plan.h"

#include <algorithm>
#include <map>
#include <tuple>

#include "causality/v1/service.pb.h"
#include "core/causality/facts.h"
#include "platform/digest.h"

namespace etrace::causality {
namespace {
struct ClosureRule {
	std::string_view gap, source, rule;
	v1::Relation relation;
	std::string_view reason;
	bool dependent_source = false;
};

const ClosureRule* closure_rule(const v1::DependencyEdge& edge, std::string_view source, bool dependent) {
	static constexpr ClosureRule rules[] = {
	        {"missing_mutex_release", "pthread_lock", "R-LOCK-01/1", v1::LOCK_RELEASE, {}},
	        {"missing_rwlock_release", "pthread_rwlock", "R-LOCK-01/1", v1::LOCK_RELEASE, {}},
	        {"missing_spin_release", "pthread_spin", "R-LOCK-01/1", v1::LOCK_RELEASE, {}},
	        {"missing_rdma_verbs", "rdma_verbs", "R-RDMA-01/2", v1::RDMA_COMPLETION, {}},
	        {"missing_runqueue_quota", "cgroup_quota", "R-QUOTA-02/1", v1::OBSERVED_ASSOCIATION,
	         "verified_cfs_rq_overlap"},
	        {"missing_runqueue_placement", "sched_detail", "R-SCHED-04/1", v1::OBSERVED_ASSOCIATION,
	         "runnable_migration"},
	        {"missing_block_service", "block_io", "R-BIO-01/1", v1::OBSERVED_ASSOCIATION, "verified_bio_overlap"},
	        {"missing_io_wait", "bio_wait", "R-BIO-01/1", v1::OBSERVED_ASSOCIATION, "verified_bio_overlap", true},
	        {"missing_wait_syscall", "futex_sync", "R-FUTEX-01/1", v1::OBSERVED_ASSOCIATION,
	         "verified_futex_word_wake"},
	        {"missing_io_uring_completion", "io_uring", "R-URING-01/1", v1::OBSERVED_ASSOCIATION,
	         "verified_io_uring_completion"},
	        {"missing_socket_wait", "tcp_socket", "R-TCP-01/1", v1::OBSERVED_ASSOCIATION,
	         "socket_retransmit_overlap"},
	        {"missing_tcp_send_or_epoll", "net_epoll", "R-TCP-02/1", v1::OBSERVED_ASSOCIATION,
	         "tcp_send_retransmit_overlap", true},
	        {"missing_nvidia_rm_ioctl", "nvidia_driver", "R-GPU-RM-01/1", v1::OBSERVED_ASSOCIATION,
	         "nvidia_rm_ioctl_overlap"},
	        {"missing_gpu_uvm_fault", "gpu_uvm", "R-GPU-UVM-01/1", v1::OBSERVED_ASSOCIATION,
	         "gpu_uvm_fault_overlap"},
	        {"missing_kernel_lock_contention", "kernel_lock", "R-LOCK-KERN-01/1", v1::OBSERVED_ASSOCIATION,
	         "kernel_lock_contention_overlap"},
	        {"missing_kernel_lock_contention", "kernel_lock", "R-LOCK-KERN-01/1", v1::OBSERVED_ASSOCIATION,
	         "mmap_lock_contention_overlap"},
	        {"missing_page_cache_wait", "page_cache", "R-VM-02/1", v1::OBSERVED_ASSOCIATION,
	         "nested_page_cache_or_writeback"}};
	for (const auto& rule : rules)
		if (rule.source == source && rule.dependent_source == dependent && rule.relation == edge.relation() &&
		    edge.grade() == (rule.reason.empty() ? v1::SEMANTIC : v1::OBSERVED) && rule.rule == edge.rule() &&
		    rule.reason == edge.reason())
			return &rule;
	return nullptr;
}
}  // namespace

std::string profile_key(const v1::ProbeProfile& profile) {
	auto key = profile;
	for (auto& source : *key.mutable_sources()) {
		source.clear_attempts();
		source.clear_resolved();
	}
	return sha256_hex(key.SerializeAsString());
}

void resolve_probe_trials(v1::Diagnosis& result, const v1::WindowInput& input, const v1::DiagnosisRequest& request) {
	const auto& prior = input.solver_policy();
	if (!prior.feedback_available())
		return;
	result.clear_closed_gaps();
	result.clear_resolved_trials();
	std::set<std::string_view> resolved;
	if (!result.truncated() && !request.capture_ref().empty() && request.trials_size() <= 64) {
		std::map<EventKey, std::vector<EventKey>> parents;
		std::map<std::string_view, std::vector<EventKey>> members;
		std::map<EventKey, std::vector<std::string_view>> gates;
		std::set<std::string_view> complete;
		for (const auto& node : result.aggregate_nodes())
			if (node.complete() && !node.aggregate_id().empty())
				complete.insert(node.aggregate_id());
		for (const auto& edge : result.aggregate_edges()) {
			if (edge.grade() != v1::SEMANTIC)
				continue;
			const auto& a = edge.prerequisite();
			const auto& b = edge.dependent();
			if (a.has_event() && complete.contains(b.aggregate_id()))
				members[b.aggregate_id()].push_back(key(a.event()));
			else if (complete.contains(a.aggregate_id()) && b.has_event())
				gates[key(b.event())].push_back(a.aggregate_id());
		}
		for (const auto& edge : result.edges())
			if (edge.grade() == v1::SEMANTIC)
				parents[key(edge.dependent())].push_back(key(edge.prerequisite()));
		std::vector<EventKey> queue{key(result.target())};
		std::set<EventKey> visited{key(result.target())};
		for (size_t i = 0; i < queue.size(); ++i) {
			auto links = gates.find(queue[i]);
			if (links != gates.end())
				for (const auto& gate : links->second) {
					auto candidates = members.extract(gate);
					if (!candidates.empty())
						for (auto id : candidates.mapped())
							if (visited.insert(id).second)
								queue.push_back(id);
				}
			auto it = parents.find(queue[i]);
			if (it == parents.end())
				continue;
			for (auto id : it->second)
				if (visited.insert(id).second)
					queue.push_back(id);
		}
		using Witness = std::tuple<std::string_view, std::string_view, std::string_view, std::string_view>;
		std::map<Witness, const v1::DependencyEdge*> witnesses;
		std::set<Witness> planned, advertised;
		for (const auto& trial : request.trials())
			planned.emplace(trial.host(), trial.source(), trial.version(), trial.gap());
		std::map<EventKey, const v1::Event*> events;
		for (const auto& event : input.events()) {
			if (!request.job_id().empty() && event.job_id() != request.job_id())
				continue;
			events.emplace(key(event.id()), &event);
			if (event.provider() != "etrace-linux" || !event.has_capabilities())
				continue;
			for (const auto& source : event.capabilities().sources()) {
				if (!source.active() || !source.unavailable_reason().empty() ||
				    source.version().empty() || (source.has_authorized() && !source.authorized()) ||
				    (source.name() == "pthread_spin" &&
				     source.version().find("acquire-only") != std::string::npos))
					continue;
				for (const auto& gap : source.resolves()) {
					const Witness candidate{event.host_id(), source.name(), source.version(), gap};
					if (planned.contains(candidate))
						advertised.insert(candidate);
				}
			}
		}
		for (const auto& edge : result.edges()) {
			if (!visited.contains(key(edge.dependent())))
				continue;
			const auto from = events.find(key(edge.prerequisite())),
			           to = events.find(key(edge.dependent()));
			if (from == events.end() || to == events.end() || from == to ||
			    from->second->host_id() != to->second->host_id())
				continue;
			for (const auto* event : {from->second, to->second}) {
				if (event->capture_ref() != request.capture_ref() ||
				    event->provider() != "etrace-linux" || event->has_gap() ||
				    event->probe_version().empty())
					continue;
				const auto* rule = closure_rule(edge, event->probe_source(), event == to->second);
				if (rule)
					witnesses.try_emplace(Witness{event->host_id(), rule->source,
					                              event->probe_version(), rule->gap},
					                      &edge);
			}
		}
		const auto target = events.find(key(result.target()));
		for (const auto& trial : request.trials()) {
			const auto& gap = trial.gap();
			const Witness witness{trial.host(), trial.source(), trial.version(), gap};
			const auto proof = witnesses.find(witness);
			if (target == events.end() || trial.host() != target->second->host_id() ||
			    trial.host().empty() || trial.has_evidence() || trial.has_dependent() ||
			    proof == witnesses.end() || !advertised.contains(witness) ||
			    std::ranges::find(prior.previous_gaps(), gap) == prior.previous_gaps().end() ||
			    std::ranges::find(result.unknown_reasons(), gap) != result.unknown_reasons().end())
				continue;
			auto& confirmed = *result.add_resolved_trials();
			confirmed = trial;
			*confirmed.mutable_evidence() = proof->second->prerequisite();
			*confirmed.mutable_dependent() = proof->second->dependent();
			resolved.insert(gap);
		}
	}
	result.set_closed_gaps(static_cast<uint32_t>(resolved.size()));
	result.set_unproductive_rounds(!resolved.empty() || result.status() == "COMPLETE"
	                                       ? 0
	                                       : std::min(2u, prior.previous_unproductive_rounds() + 1));
}

void apply_probe_feedback(v1::ProbeProfile& profile, const v1::PlanAssignment& assignment, std::string_view host) {
	const auto key = profile_key(profile);
	if (assignment.feedback_profile() != key || assignment.feedback_size() > 32)
		return;
	for (auto& source : *profile.mutable_sources()) {
		for (const auto& trial : assignment.feedback()) {
			if ((!host.empty() && trial.host() != host) || trial.profile() != key ||
			    trial.source() != source.name() || trial.version() != source.version() ||
			    trial.gap() != source.gap() || trial.resolved() > trial.attempts() ||
			    trial.attempts() > 256 || UINT32_MAX - source.attempts() < trial.attempts())
				continue;
			source.set_attempts(source.attempts() + trial.attempts());
			source.set_resolved(source.resolved() + trial.resolved());
			break;
		}
	}
}

}  // namespace etrace::causality
