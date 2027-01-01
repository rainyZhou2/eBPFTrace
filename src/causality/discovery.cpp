#include "causality/discovery.h"

#include <algorithm>
#include <iterator>

#include "causality/rules.h"

#include "analysis/storage_io.h"
#include "analysis/transfer.h"

namespace etrace::causality {
namespace {

template <typename Callback>
void identities(const v1::Event& e, Callback apply) {
	if (e.has_actor()) {
		apply(e.actor());
	}
	for (const auto& r : e.resources()) {
		if (!e.has_actor() || key(e.actor()) != key(r)) {
			apply(r);
		}
	}
}

bool dispatch(const v1::Event& e) {
	return e.has_transition() && e.transition().previous() == v1::RUNNABLE && e.transition().next() == v1::RUNNING;
}

bool cpu_work(const v1::Event& e) {
	return e.has_execution() &&
	       (e.execution().kind() == v1::CPU_RUNNABLE || e.execution().kind() == v1::CPU_EXECUTION);
}

bool invalidates_thread(const v1::Event& e) {
	return e.has_transition() && (e.transition().next() == v1::EXITED || e.transition().next() == v1::UNKNOWN);
}

bool same_lock_handoff(const v1::Event& wait, const v1::Event& acquire) {
	return wait.wait().completion_relation() == v1::LOCK_RELEASE && !wait.wait().wait_id().empty() &&
	       wait.wait().wait_id() == acquire.synchronization().matched_operation() &&
	       wait.wait().prerequisites_size() == 1 && has_resource(acquire, wait.wait().prerequisites(0));
}

bool launch(const v1::Event& e) {
	return e.has_activity() && e.activity().activity_kind() == "cuda_api";
}

bool device_work(const v1::Event& e) {
	return e.has_activity() && !launch(e) && e.activity().activity_kind() != "cuda_sync" &&
	       !e.activity().activity_kind().ends_with("_error");
}

}  // namespace

void DependencyIndex::Match::add(const v1::Event& event) {
	if (!first) {
		first = &event;
	} else if (first != &event && !second) {
		second = &event;
	}
}

int64_t DependencyIndex::thread_time(const v1::Event& event, const v1::ClockStamp& stamp) const {
	const auto it = monotonic_epochs_.find({event.host_id(), key(event.actor())});
	return it != monotonic_epochs_.end() && it->second ? static_cast<int64_t>(stamp.raw_ns())
	                                                   : stamp.normalized_ns();
}

DependencyIndex::DependencyIndex(const Window& window) : window_(window) {
	// Independent wall-clock fits can reverse adjacent local events. Use raw time only for a single clock epoch.
	for (const auto& [_, event] : window.events) {
		if (window.interrupted())
			return;
		if (event->actor().kind() != "thread")
			continue;
		const auto& begin = start(*event);
		const auto& finish = dependency_time(*event, true);
		auto [it, inserted] = monotonic_epochs_.try_emplace(Actor{event->host_id(), key(event->actor())},
		                                                    begin.calibration_epoch());
		if ((!inserted && it->second != begin.calibration_epoch()) || begin.domain() != "monotonic" ||
		    !comparable(*event, begin, *event, finish) || begin.raw_ns() > INT64_MAX ||
		    finish.raw_ns() > INT64_MAX)
			it->second = 0;
	}
	for (const auto& [_, event] : window.events) {
		if (window.interrupted())
			return;
		const auto& e = *event;
		const auto type = linux_observation(e);
		if (type != LinuxObservation::none && start(e).domain() == "monotonic") {
			auto index_obs = [&](const v1::Identity* id) {
				if (id && valid(*id)) {
					auto& timeline = observations_[{
					        type, {e.host_id(), key(*id)}, start(e).calibration_epoch()}];
					timeline.push_back({&e, dependency_time(e, true).raw_ns()});
				}
			};
			if (type == LinuxObservation::block) {
				index_obs(local_resource(e, "bio"));
			} else if (type == LinuxObservation::retransmit) {
				index_obs(local_resource(e, "socket_cookie"));
			} else if (type == LinuxObservation::interrupt) {
				index_obs(local_resource(e, "cpu"));
			} else if (type == LinuxObservation::futex) {
				index_obs(local_resource(e, "futex_word"));
			} else if (type == LinuxObservation::io_uring) {
				index_obs(local_resource(e, "io_uring_ring"));
			} else if (type == LinuxObservation::gpu_uvm_fault) {
				index_obs(local_resource(e, "gpu_uvm_domain"));
			} else if (type == LinuxObservation::kernel_lock) {
				index_obs(&e.actor());
				index_obs(local_resource(e, "mmap_lock"));
			} else {
				index_obs(&e.actor());
			}
		}
		identities(e, [&](const v1::Identity& r) {
			auto add = [&](v1::Relation relation, std::string_view op = {}, uint64_t sequence = 0) {
				producers_[{relation, e.host_id(), key(r), op, sequence}].add(e);
			};
			if (r.kind() == "thread" && key(e.actor()) == key(r)) {
				if (e.transition().next() == v1::RUNNABLE) {
					if (!e.transition().runnable_id().empty()) {
						add(v1::SCHED_DISPATCH, e.transition().runnable_id());
					}
					if (e.transition().previous() == v1::BLOCKED &&
					    !e.transition().wait_id().empty()) {
						add(v1::SCHED_WAKE, e.transition().wait_id());
					}
				}
				const auto& finish = dependency_time(e, true);
				if (time_range(finish) &&
				    (cpu_work(e) || dispatch(e) || invalidates_thread(e) ||
				     (e.has_wait() && e.wait().outcome() == v1::SATISFIED &&
				      e.wait().mode() != v1::OPAQUE) ||
				     (e.synchronization().action() == v1::Synchronization::ACQUIRE &&
				      e.synchronization().outcome() == v1::SATISFIED))) {
					auto& slot = thread_order_[{e.host_id(), key(r)}][thread_time(e, finish)];
					if (slot.first && same_lock_handoff(*slot.first, e)) {
						return;
					}
					if (slot.first && ((dispatch(*slot.first) && cpu_work(e)) ||
					                   same_lock_handoff(e, *slot.first))) {
						slot = {};
					}
					if (!slot.first || !dispatch(e) || !cpu_work(*slot.first)) {
						slot.add(e);
					}
				}
			} else if (r.kind() == "cfs_rq_throttle" && stable(r) &&
			           e.execution().kind() == v1::RESOURCE_SERVICE) {
				add(v1::OBSERVED_ASSOCIATION);
			} else if (r.kind() == "cgroup_cpu" && e.execution().kind() == v1::RESOURCE_SERVICE &&
			           e.execution().has_end() && time_range(e.execution().end()) &&
			           std::ranges::any_of(e.resources(), [](const auto& identity) {
				           return identity.kind() == "cpu_stat_delta" ||
				                  identity.kind() == "cfs_rq_candidate";
			           })) {
				if (time_range(start(e)) &&
				    start(e).normalized_ns() < e.execution().end().normalized_ns()) {
					auto& samples = quota_samples_[{e.host_id(), key(r)}][start(e).normalized_ns()];
					samples.keep_latest_end(e);
				}
			} else if (r.kind() == "lock" && e.synchronization().action() == v1::Synchronization::RELEASE) {
				add(v1::OBSERVED_ASSOCIATION);
				if (!e.synchronization().matched_operation().empty()) {
					add(v1::LOCK_RELEASE, e.synchronization().matched_operation());
				}
			} else if (r.kind() == "cuda_stream" && device_work(e)) {
				if (e.activity().has_stream_sequence()) {
					add(v1::CUDA_STREAM_ORDER, {}, e.activity().stream_sequence());
				}
				if (e.activity().has_end() && time_range(e.activity().end())) {
					stream_order_[{e.host_id(), key(r)}][e.activity().end().normalized_ns()].add(e);
				}
			} else if (r.kind() == "cuda_stream" &&
			           e.synchronization().action() == v1::Synchronization::CUDA_EVENT_GATE &&
			           e.synchronization().has_stream_prefix()) {
				auto& gates = gates_[{v1::CUDA_EVENT_RECORD,
				                      e.host_id(),
				                      key(r),
				                      {},
				                      e.synchronization().stream_prefix()}];
				for (const auto& record : e.resources()) {
					if (record.kind() == "cuda_event_record") {
						gates.push_back({&e, &record});
					}
				}
			} else if (r.kind() == "cuda_event_record" &&
			           e.synchronization().action() == v1::Synchronization::CUDA_EVENT_COMPLETE) {
				add(v1::CUDA_EVENT_RECORD);
			} else if (r.kind() == "rdma_wr" && e.rdma().action() == v1::RdmaActivity::POST) {
				add(v1::RDMA_POST);
			} else if (r.kind() == "rdma_wr" && e.rdma().action() == v1::RdmaActivity::COMPLETION) {
				add(v1::RDMA_COMPLETION);
			} else if (r.kind() == "cuda_command" && launch(e)) {
				add(v1::CUDA_SUBMISSION);
			} else if (r.kind() == "cuda_external" && e.workload_phase().phase() == "CHECKPOINT_WAIT") {
				add(v1::EXECUTION_ORDER);
			} else if (r.kind() == "cuda_external" && device_work(e)) {
				add(v1::CUDA_COLLECTIVE);
			} else if (r.kind() == "collective_transfer" && e.collective().phase() == v1::DEVICE_READY) {
				transfers_[{Collectives::key(e.collective()), key(r)}].add(e);
			}
		});
	}
	for (auto& [_, timeline] : observations_) {
		if (window.interrupted())
			return;
		std::ranges::stable_sort(timeline, {}, [](const auto& item) { return start(*item.event).raw_ns(); });
		uint64_t latest = 0;
		for (auto& item : timeline) {
			latest = std::max(latest, item.latest_end);
			item.latest_end = latest;
		}
	}
	for (auto& [_, timeline] : quota_samples_) {
		Match prefix;
		for (auto& [begin, sample] : timeline) {
			prefix.keep_latest_end(*sample.first);
			if (sample.second)
				prefix.keep_latest_end(*sample.second);
			sample = prefix;
		}
	}
}

void DependencyIndex::Match::keep_latest_end(const v1::Event& event) {
	if (first == &event || second == &event)
		return;
	const auto finish = event.execution().end().normalized_ns();
	if (!first || first->execution().end().normalized_ns() < finish) {
		second = first;
		first = &event;
	} else if (!second || second->execution().end().normalized_ns() < finish) {
		second = &event;
	}
}

const DependencyIndex::Match* DependencyIndex::preceding(const Timelines& timelines, const v1::Event& e,
                                                         const v1::Identity& r, int64_t at) {
	auto it = timelines.find({e.host_id(), key(r)});
	if (it == timelines.end() || !time_range(start(e))) {
		return nullptr;
	}
	auto before = it->second.upper_bound(at);
	return before == it->second.begin() ? nullptr : &std::prev(before)->second;
}

DependencyIndex::Match DependencyIndex::quota_overlap(const v1::Event& e, const v1::Identity& r) const {
	auto it = quota_samples_.find({e.host_id(), key(r)});
	if (it == quota_samples_.end() || !time_range(start(e)) || !time_range(e.execution().end())) {
		return {};
	}
	auto sample = it->second.lower_bound(e.execution().end().normalized_ns());
	if (sample == it->second.begin()) {
		return {};
	}
	--sample;
	Match result;
	for (const auto* service : {sample->second.first, sample->second.second}) {
		if (service && !window_.scan_candidates())
			return {};
		if (service && service->execution().end().normalized_ns() > start(e).normalized_ns()) {
			result.add(*service);
		}
	}
	return result;
}

std::span<const DependencyIndex::Gate> DependencyIndex::stream_gates(const v1::Event& e, const v1::Identity& r,
                                                                     std::set<std::string>& reasons) const {
	const auto sequence = e.activity().stream_sequence();
	if (!sequence) {
		return {};
	}
	auto it = gates_.find({v1::CUDA_EVENT_RECORD, e.host_id(), key(r), {}, sequence - 1});
	if (it == gates_.end()) {
		return {};
	}
	if (it->second.size() > 32) {
		reasons.insert("cuda_gate_budget_exhausted");
		return {};
	}
	return it->second;
}

std::vector<v1::Dependency> DependencyIndex::discover(const v1::Event& e, std::set<std::string>& reasons) const {
	if (e.has_storage_io())
		return storage_dependencies(window_, e, reasons);
	if (e.has_transfer_segment())
		return transfer_dependencies(window_, e, reasons);
	std::vector<v1::Dependency> result;
	std::set<EventKey> included;
	std::set<std::pair<v1::Relation, ResourceKey>> explicit_keys;
	bool peer_binding = false;
	bool transfer_declared = false;
	for (const auto& dep : e.dependencies()) {
		included.insert(key(dep.prerequisite()));
		explicit_keys.emplace(dep.relation(), key(dep.resource()));
		if (dep.relation() == v1::COLLECTIVE_PHASE) {
			const auto* parent = window_.find_event(key(dep.prerequisite()));
			peer_binding |= parent && parent->collective().rank() != e.collective().rank();
		}
	}
	auto append = [&](const v1::Event* parent, const v1::Identity& r, v1::Relation relation) {
		if (!parent || parent == &e || !included.insert(key(parent->id())).second) {
			return;
		}
		if (result.size() >= (relation == v1::COLLECTIVE_PHASE ? window_.candidate_limit() : 128)) {
			reasons.insert("discovery_budget_exhausted");
			return;
		}
		auto& binding = result.emplace_back();
		binding.set_relation(relation);
		*binding.mutable_resource() = r;
		*binding.mutable_prerequisite() = parent->id();
	};
	auto use = [&](const Match& match, const v1::Identity& r, v1::Relation relation) {
		if (!window_.scan_candidates(match.second ? 2 : 1))
			return;
		if (match.second) {
			reasons.insert("ambiguous_prerequisite");
			append(match.first, r, v1::OBSERVED_ASSOCIATION);
			append(match.second, r, v1::OBSERVED_ASSOCIATION);
		} else {
			append(match.first, r, relation);
		}
	};
	auto find = [&](const v1::Identity& r, v1::Relation relation, std::string_view op = {}, uint64_t seq = 0) {
		if (explicit_keys.contains({relation, key(r)})) {
			return true;
		}
		const auto it = producers_.find({relation, e.host_id(), key(r), op, seq});
		if (it == producers_.end()) {
			return false;
		}
		use(it->second, r, relation);
		return true;
	};

	size_t remaining = std::min<size_t>(128, window_.candidate_limit());
	auto overlaps = [&](LinuxObservation type, const v1::Identity& resource) {
		if (!end(e) || start(e).domain() != "monotonic" || !elapsed(start(e), *end(e)))
			return false;
		const auto it = observations_.find({type, {e.host_id(), key(resource)}, start(e).calibration_epoch()});
		if (it == observations_.end())
			return false;
		const auto& timeline = it->second;
		auto before = std::ranges::lower_bound(timeline, end(e)->raw_ns(), {},
		                                       [](const auto& item) { return start(*item.event).raw_ns(); });
		bool found = false;
		while (before != timeline.begin()) {
			if (!window_.scan_candidates())
				break;
			const auto& item = *--before;
			const auto& candidate = *item.event;
			const auto begin = start(candidate).raw_ns();
			if (begin < start(e).raw_ns() &&
			    ((type != LinuxObservation::interrupt && type != LinuxObservation::futex &&
			      type != LinuxObservation::kernel_lock && type != LinuxObservation::io_uring &&
			      type != LinuxObservation::gpu_driver && type != LinuxObservation::gpu_uvm_fault) ||
			     item.latest_end <= start(e).raw_ns()))
				break;
			if (!remaining) {
				reasons.insert("discovery_budget_exhausted");
				break;
			}
			--remaining;
			if ((type == LinuxObservation::interrupt || type == LinuxObservation::kernel_lock ||
			     type == LinuxObservation::gpu_driver || type == LinuxObservation::gpu_uvm_fault) &&
			    dependency_time(candidate, true).raw_ns() <= start(e).raw_ns())
				continue;
			if (type == LinuxObservation::futex &&
			    dependency_time(candidate, true).raw_ns() < start(e).raw_ns())
				continue;
			if (type == LinuxObservation::io_uring &&
			    (dependency_time(candidate, true).raw_ns() < start(e).raw_ns() ||
			     dependency_time(candidate, true).raw_ns() > end(e)->raw_ns()))
				continue;
			if (type == LinuxObservation::memory &&
			    dependency_time(candidate, true).raw_ns() > end(e)->raw_ns())
				continue;
			found = true;
			append(&candidate, resource, v1::OBSERVED_ASSOCIATION);
		}
		return found;
	};
	if (e.has_wait() || e.execution().kind() == v1::RESOURCE_SERVICE) {
		if (const auto* bio = local_resource(e, "bio"); bio && !local_resource(e, "block_request")) {
			const bool request = stable(*bio) && overlaps(LinuxObservation::block, *bio);
			if (!request)
				reasons.insert("missing_block_service");
			if (!request || !local_resource(e, "bio_completed"))
				reasons.insert("missing_io_wait");
		}
		if (e.has_wait() && (local_resource(e, "tcp_wait_data") || local_resource(e, "tcp_send_wait") ||
		                     local_resource(e, "epoll_wait"))) {
			if (const auto* socket = local_resource(e, "socket_cookie"); socket && stable(*socket)) {
				overlaps(LinuxObservation::retransmit, *socket);
			} else if (local_resource(e, "tcp_wait_data")) {
				reasons.insert("missing_socket_wait");
			} else {
				reasons.insert("missing_tcp_send_or_epoll");
			}
		}
		bool io_uring_matched = false;
		if (e.has_wait() && e.wait().outcome() == v1::SATISFIED) {
			if (const auto* fw = local_resource(e, "futex_word"); fw && stable(*fw))
				overlaps(LinuxObservation::futex, *fw);
			if (const auto* ring = local_resource(e, "io_uring_ring"); ring && stable(*ring))
				io_uring_matched = overlaps(LinuxObservation::io_uring, *ring);
		}
		if (e.has_wait()) {
			if (local_resource(e, "missing_io_uring") || local_resource(e, "io_uring_wait") ||
			    (local_resource(e, "io_uring_ring") && e.wait().outcome() == v1::SATISFIED &&
			     !io_uring_matched))
				reasons.insert("missing_io_uring_completion");
			if (local_resource(e, "rdma_cq_wait") && !local_resource(e, "rdma_cq_channel"))
				reasons.insert("missing_rdma_verbs");
			const bool actor_klock =
			        stable(e.actor()) && overlaps(LinuxObservation::kernel_lock, e.actor());
			const bool actor_gpu_rm =
			        stable(e.actor()) && overlaps(LinuxObservation::gpu_driver, e.actor());
			if ((local_resource(e, "nvidia_device") || local_resource(e, "rm_escape")) && !actor_gpu_rm)
				reasons.insert("missing_nvidia_rm_ioctl");
			if (const auto* mm = local_resource(e, "mmap_lock"); mm && stable(*mm)) {
				if (!overlaps(LinuxObservation::kernel_lock, *mm) && !actor_klock)
					reasons.insert("missing_kernel_lock_contention");
			} else if (local_resource(e, "kernel_lock_expected") && !actor_klock) {
				reasons.insert("missing_kernel_lock_contention");
			}
			if (const auto* dom = local_resource(e, "gpu_uvm_domain"); dom && stable(*dom)) {
				if (!overlaps(LinuxObservation::gpu_uvm_fault, *dom))
					reasons.insert("missing_gpu_uvm_fault");
			}
			if (local_resource(e, "folio_token") || local_resource(e, "page_cache")) {
				if (!stable(e.actor()) || !overlaps(LinuxObservation::memory, e.actor()))
					reasons.insert("missing_page_cache_wait");
			}
		}
		if (e.has_wait() && local_resource(e, "condvar_wait"))
			reasons.insert("unverified_condvar_waker");
		if (e.has_execution() && local_resource(e, "page_fault") && stable(e.actor())) {
			overlaps(LinuxObservation::memory, e.actor());
			overlaps(LinuxObservation::kernel_lock, e.actor());
			if (const auto* mm = local_resource(e, "mmap_lock"); mm && stable(*mm))
				overlaps(LinuxObservation::kernel_lock, *mm);
		}
		if (e.has_execution() && local_resource(e, "gpu_uvm_ioctl")) {
			if (const auto* dom = local_resource(e, "gpu_uvm_domain"); dom && stable(*dom))
				overlaps(LinuxObservation::gpu_uvm_fault, *dom);
		}
	}
	if (e.has_wait()) {
		if (e.wait().outcome() != v1::SATISFIED || e.wait().mode() == v1::OPAQUE) {
			return result;
		}
		for (const auto& r : e.wait().prerequisites()) {
			if (window_.stopped())
				break;
			auto rel = e.wait().completion_relation();
			if (rel == v1::SCHED_WAKE || rel == v1::LOCK_RELEASE) {
				find(r, rel, e.wait().wait_id());
			} else if (rel == v1::CUDA_EVENT_RECORD || rel == v1::RDMA_COMPLETION) {
				find(r, rel);
			}
		}
		return result;
	}

	const auto phase = e.collective().phase();
	if ((launch(e) || phase == v1::HOST_ARRIVAL || cpu_work(e)) && e.actor().kind() == "thread" &&
	    time_range(start(e)) && !explicit_keys.contains({v1::THREAD_ORDER, key(e.actor())})) {
		const auto at = thread_time(e, start(e));
		if (const auto* match = preceding(thread_order_, e, e.actor(), at)) {
			if (invalidates_thread(*match->first)) {
				reasons.insert("thread_lifetime_boundary");
			} else if (!cpu_work(e) ||
			           thread_time(*match->first, dependency_time(*match->first, true)) == at) {
				use(*match, e.actor(), v1::THREAD_ORDER);
			}
		}
	}

	if (e.execution().kind() == v1::CPU_RUNNABLE && stable(e.actor())) {
		if (const auto* cpu = local_resource(e, "cpu"))
			overlaps(LinuxObservation::interrupt, *cpu);
		overlaps(LinuxObservation::migration, e.actor());
	}

	if (e.execution().kind() == v1::CPU_RUNNABLE) {
		for (const auto& resource : e.resources()) {
			if (resource.kind() == "cfs_rq_throttle" && stable(resource))
				find(resource, v1::OBSERVED_ASSOCIATION);
		}
	}
	const v1::Identity* group = nullptr;
	identities(e, [&](const v1::Identity& r) {
		if (window_.stopped())
			return;
		if (r.kind() == "cgroup_cpu" && e.execution().kind() == v1::CPU_RUNNABLE) {
			const auto samples = quota_overlap(e, r);
			append(samples.first, r, v1::INFERRED_ASSOCIATION);
			append(samples.second, r, v1::INFERRED_ASSOCIATION);
		} else if (r.kind() == "thread" && dispatch(e) && !e.transition().runnable_id().empty()) {
			find(r, v1::SCHED_DISPATCH, e.transition().runnable_id());
		} else if (r.kind() == "lock" && e.synchronization().action() == v1::Synchronization::ACQUIRE) {
			if (e.synchronization().matched_operation().empty()) {
				find(r, v1::OBSERVED_ASSOCIATION);
			} else if (!find(r, v1::LOCK_RELEASE, e.synchronization().matched_operation())) {
				reasons.insert("missing_lock_release");
			}
		} else if (r.kind() == "cuda_stream" &&
		           e.synchronization().action() == v1::Synchronization::CUDA_EVENT_COMPLETE &&
		           e.synchronization().stream_prefix() > 0) {
			const auto prefix = e.synchronization().stream_prefix();
			const auto* drained = local_resource(e, "cuda_stream_drained");
			const bool drained_before_window =
			        drained && stable(*drained) && drained->generation() == r.generation() &&
			        drained->opaque_id() == std::to_string(prefix) &&
			        !window_.gaps.contains(e.id().source_instance()) &&
			        preceding(stream_order_, e, r, start(e).normalized_ns()) == nullptr;
			if (!find(r, v1::CUDA_STREAM_ORDER, {}, prefix) && !drained_before_window) {
				reasons.insert("missing_cuda_stream_order");
			}
		} else if (r.kind() == "cuda_stream" && device_work(e)) {
			const auto seq = e.activity().stream_sequence();
			for (const auto& gate : stream_gates(e, r, reasons)) {
				if (!window_.scan_candidates())
					return;
				const auto first = result.size();
				if (!find(*gate.record, v1::CUDA_EVENT_RECORD)) {
					reasons.insert("missing_cuda_event_record");
				}
				if (result.size() == first + 1 && result.back().relation() == v1::CUDA_EVENT_RECORD) {
					*result.back().mutable_via_gate() = gate.event->id();
				}
			}
			const auto* drained = local_resource(e, "cuda_stream_drained");
			const bool drained_before_window =
			        seq > 1 && drained && stable(*drained) && drained->generation() == r.generation() &&
			        drained->opaque_id() == std::to_string(seq - 1) &&
			        !window_.gaps.contains(e.id().source_instance()) &&
			        preceding(stream_order_, e, r, start(e).normalized_ns()) == nullptr;
			if (!e.activity().has_stream_sequence() ||
			    (seq > 1 && !find(r, v1::CUDA_STREAM_ORDER, {}, seq - 1) && !drained_before_window)) {
				if (const auto* match = preceding(stream_order_, e, r, start(e).normalized_ns())) {
					use(*match, r, v1::OBSERVED_ASSOCIATION);
				}
				reasons.insert("missing_cuda_stream_order");
			}
		} else if (r.kind() == "cuda_event_record" &&
		           e.synchronization().action() == v1::Synchronization::CUDA_EVENT_GATE) {
			if (!find(r, v1::CUDA_EVENT_RECORD)) {
				reasons.insert("missing_cuda_event_record");
			}
		} else if (r.kind() == "rdma_wr" && e.rdma().action() == v1::RdmaActivity::WAITER_RESUME) {
			find(r, v1::RDMA_COMPLETION);
		} else if (r.kind() == "rdma_wr" && e.rdma().action() == v1::RdmaActivity::COMPLETION) {
			find(r, v1::RDMA_POST);
		} else if (r.kind() == "cuda_command" && device_work(e)) {
			if (!find(r, v1::CUDA_SUBMISSION)) {
				reasons.insert("missing_cuda_submission");
			}
		} else if (r.kind() == "cuda_external" && e.activity().activity_kind() == "cuda_kernel") {
			find(r, v1::EXECUTION_ORDER);
		} else if (r.kind() == "cuda_external" && phase == v1::DEVICE_READY) {
			if (!find(r, v1::CUDA_COLLECTIVE)) {
				reasons.insert("missing_cuda_command");
			}
		} else if (r.kind() == "operation_bridge" && phase == v1::HOST_ARRIVAL &&
		           e.provider() == "etrace-nccl") {
			auto candidates = window_.events_for_resource(key(r));
			const auto* match = candidates.size() == 2
			                            ? (candidates[0] == &e ? candidates[1] : candidates[0])
			                            : nullptr;
			if (match && window_.scan_candidates() && window_.collective_binds(*match, e, r))
				append(match, r, v1::COLLECTIVE_PHASE);
			else
				reasons.insert("unverified_collective_bridge");
		} else if (r.kind() == "nccl_copy_scope" && phase == v1::DEVICE_COMPLETE) {
			const auto records = window_.events_for_resource(key(r));
			if (records.size() > 65) {
				reasons.insert("discovery_budget_exhausted");
			} else {
				for (const auto* work : records) {
					if (!window_.scan_candidates())
						return;
					if (work->activity().activity_kind() == "communication_progress")
						append(work, r, v1::EXECUTION_ORDER);
				}
			}
		} else if (r.kind() == "communication_progress" && e.has_collective()) {
			const auto& c = e.collective();
			auto service = [&](const v1::EventId& ref) {
				if (!window_.scan_candidates())
					return;
				if (const auto* work = window_.find_event(key(ref)))
					append(work, r, v1::EXECUTION_ORDER);
				else
					reasons.insert("communication_progress_unknown");
			};
			if (c.has_progress_service())
				service(c.progress_service());
			else if (c.progress_services().empty())
				reasons.insert("communication_progress_unknown");
			else
				for (const auto& ref : c.progress_services()) {
					if (window_.stopped())
						return;
					service(ref);
				}
		} else if ((r.kind() == "rdma_transfer" || r.kind() == "rdma_receive") && e.has_collective()) {
			auto candidates = window_.events_for_resource(key(r));
			bool matched = false;
			if (candidates.size() <= 256)
				for (auto* event : candidates) {
					if (!window_.scan_candidates())
						return;
					const auto& t = event->transfer_segment();
					if (t.stage() != v1::TransferSegment::REMOTE_CONSUME ||
					    t.channel() != e.collective().channel() ||
					    t.segment() != e.collective().segment())
						continue;
					if (transfer_binding(window_, *event, e, r)) {
						append(event, r, v1::RELATION_TRANSFER_PAIR);
						matched = true;
					}
					break;
				}
			if (!matched)
				reasons.insert("transport_unverified");
		} else if (r.kind() == "collective_transfer" && phase >= v1::TRANSFER) {
			transfer_declared = true;
			if (phase == v1::TRANSFER && e.collective().role() == v1::CollectiveActivity::SEND) {
				peer_binding = true;
				return;
			}
			auto it = transfers_.find({Collectives::key(e.collective()), key(r)});
			if (it != transfers_.end()) {
				peer_binding = true;
				use(it->second, r, v1::COLLECTIVE_PHASE);
			} else {
				reasons.insert("missing_peer_phase_binding");
			}
		} else if (r.kind() == "collective_group" && e.has_collective()) {
			group = &r;
		}
	});
	if (group && !window_.stopped()) {
		bool truncated = false;
		const auto* operation = window_.collectives.find(e.collective());
		const bool pair = operation && operation->operation == Collectives::Operation::pair;
		const auto limit = std::min(window_.candidate_limit(), window_.scans_left());
		const auto parents = window_.collectives.predecessors(e, !peer_binding && !(pair && transfer_declared),
		                                                      truncated, limit);
		for (const auto* parent : parents) {
			if (!window_.scan_candidates())
				break;
			if (parent->collective().rank() == e.collective().rank() || pair) {
				append(parent, *group, v1::COLLECTIVE_PHASE);
			} else {
				append(parent, *group, v1::OBSERVED_ASSOCIATION);
				reasons.insert("missing_peer_phase_binding");
			}
		}
		if (truncated) {
			if (!window_.scans_left() && !window_.scan_candidates())
				return result;
			reasons.insert("discovery_budget_exhausted");
		}
	}
	return result;
}

void DependencyIndex::append_peer_context(v1::Diagnosis& report, std::set<EventKey>& evidence, size_t max_edges) const {
	std::set<EventKey> seen;
	std::vector<const v1::Event*> peers;
	for (const auto& link : report.edges()) {
		if (window_.stopped())
			return;
		if (link.grade() != v1::OBSERVED || link.relation() != v1::OBSERVED_ASSOCIATION) {
			continue;
		}
		const auto* a = window_.find_event(key(link.prerequisite()));
		const auto* b = window_.find_event(key(link.dependent()));
		if (a && b && a->has_collective() && b->has_collective() &&
		    a->collective().rank() != b->collective().rank() && seen.insert(key(a->id())).second) {
			peers.push_back(a);
		}
	}
	std::set<std::string> gaps;
	for (size_t i = 0; i < peers.size(); ++i) {
		if (window_.stopped())
			return;
		const auto& event = *peers[i];
		auto bindings = discover(event, gaps);
		for (const auto& binding : event.dependencies()) {
			if (!window_.scan_candidates())
				return;
			bindings.push_back(binding);
		}
		for (const auto& binding : bindings) {
			if (window_.stopped())
				return;
			if (static_cast<size_t>(report.edges_size()) >= max_edges) {
				report.set_truncated(true);
				return;
			}
			const auto* before = window_.find_event(key(binding.prerequisite()));
			if (!before || before->host_id() != event.host_id() ||
			    (before->has_collective() && event.has_collective() &&
			     before->collective().rank() != event.collective().rank())) {
				continue;
			}
			auto edge = evaluate(window_, event, binding);
			if (edge.grade() != v1::SEMANTIC && edge.grade() != v1::OBSERVED) {
				continue;
			}
			edge.set_grade(v1::OBSERVED);
			edge.set_reason("peer_candidate_context");
			if (!window_.admit_witness(v1::Diagnosis::kEdgesFieldNumber, edge))
				return;
			for (const auto& id : edge.evidence_refs()) {
				evidence.insert(key(id));
			}
			*report.add_edges() = std::move(edge);
			if (seen.insert(key(before->id())).second) {
				peers.push_back(before);
			}
		}
	}
}

}  // namespace etrace::causality
