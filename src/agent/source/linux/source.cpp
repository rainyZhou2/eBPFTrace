#include "agent/source/linux/source.h"
#include "agent/source/offcpu/bpf_object.h"

#include <bpf/bpf.h>
#include <bpf/btf.h>
#include <bpf/libbpf.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <bitset>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <format>
#include <fstream>
#include <set>
#include <span>
#include <stdexcept>
#include <thread>

#include "agent/source/linux/catalog.h"
#include "agent/source/linux/cgroup.h"
#include "agent/source/linux/decoder.h"
#include "agent/source/linux/targets.h"
#include "symbol/elf.h"

namespace etrace::agent::linux_source {
namespace objects {
extern const std::string_view linux_core;
}

namespace {
using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using causality::CapabilitySet;
using causality::Status;
using Object = std::unique_ptr<bpf_object, decltype(&bpf_object__close)>;
using Btf = std::unique_ptr<btf, decltype(&btf__free)>;
using Ring = std::unique_ptr<ring_buffer, decltype(&ring_buffer__free)>;
using Link = std::unique_ptr<bpf_link, decltype(&bpf_link__destroy)>;
using Links = std::vector<Link>;
using Enabled = std::bitset<names.size()>;

Enabled shareable() {
	Enabled selected;
	for (auto id : {sched, detail, futex, reclaim, fault, compaction, numa, memcg, nvidia_rm, klock, pcache})
		selected.set(id);
	return selected;
}

using PthreadSymbol = std::pair<const char*, unsigned>;
constexpr PthreadSymbol mutex_symbols[]{
        {"pthread_mutex_init", LS_INIT},
        {"pthread_mutex_destroy", LS_DESTROY},
        {"pthread_mutex_lock", LS_LOCK},
        {"pthread_mutex_unlock", LS_UNLOCK},
};
constexpr PthreadSymbol rwlock_symbols[]{
        {"pthread_rwlock_init", LS_RW_INIT},     {"pthread_rwlock_destroy", LS_RW_DESTROY},
        {"pthread_rwlock_rdlock", LS_READ_LOCK}, {"pthread_rwlock_wrlock", LS_WRITE_LOCK},
        {"pthread_rwlock_unlock", LS_RW_UNLOCK},
};
constexpr PthreadSymbol spin_symbols[]{
        {"pthread_spin_init", LS_SPIN_INIT},
        {"pthread_spin_destroy", LS_SPIN_DESTROY},
        {"pthread_spin_lock", LS_SPIN_LOCK},
        {"pthread_spin_unlock", LS_SPIN_UNLOCK},
};
constexpr PthreadSymbol cond_symbols[]{
        {"pthread_cond_wait", LS_COND_WAIT},
        {"pthread_cond_timedwait", LS_COND_TIMED},
        {"pthread_cond_signal", LS_COND_SIGNAL},
        {"pthread_cond_broadcast", LS_COND_BROADCAST},
};
constexpr PthreadSymbol rdma_symbols[]{
        {"ibv_get_cq_event", LS_RDMA_CQ_WAIT},
        {"ibv_reg_mr", LS_RDMA_REG_MR},
};

struct ProbeGroup {
	std::array<const char*, 7> programs;
	uint32_t cost;
	const char* resolves;
	std::span<const PthreadSymbol> symbols{};
	// Trampoline (fentry/fexit) replacement for programs, tried first.
	std::array<const char*, 7> trampoline{};
};

constexpr std::array<ProbeGroup, names.size()> groups{{
        {{"ls_switch", "ls_waking", "ls_wake", "ls_new", "ls_fork", "ls_exec", "ls_exit"}, 500, "missing_prerequisite"},
        {{"ls_futex", "ls_futex_end"}, 400, "missing_wait_syscall"},
        {{"ls_mutex"}, 600, "missing_mutex_release", mutex_symbols},
        {{"ls_reclaim", "ls_reclaim_end"}, 300, nullptr},
        {{"ls_issue", "ls_complete", "ls_requeue"}, 300, "missing_block_service"},
        {{"ls_throttle", "ls_throttled", "ls_unthrottle"},
         100,
         "missing_runqueue_quota",
         {},
         {"ls_throttle_exit", "ls_unthrottle_entry"}},
        {{"ls_migrate", "ls_cgroup_move", "ls_pi_priority"}, 200, "missing_runqueue_placement"},
        {{"ls_pthread_rw"}, 200, "missing_rwlock_release", rwlock_symbols},
        {{"ls_pthread_spin"}, 200, "missing_spin_release", spin_symbols},
        {{"ls_pthread_cond"}, 200, nullptr, cond_symbols},
        {{"ls_fault", "ls_fault_end"}, 1000, nullptr, {}, {"ls_fault_entry", "ls_fault_exit"}},
        {{"ls_compact", "ls_compact_end"}, 100, nullptr},
        {{"ls_numa", "ls_numa_end"}, 300, nullptr, {}, {"ls_numa_entry", "ls_numa_exit"}},
        {{"ls_memcg", "ls_memcg_end"}, 200, nullptr},
        {{"ls_bio_wait", "ls_bio_end", "ls_bio_done", "ls_frontmerge", "ls_backmerge"},
         300,
         "missing_io_wait",
         {},
         {"ls_bio_wait_entry", "ls_bio_wait_exit", "ls_bio_done", "ls_frontmerge", "ls_backmerge"}},
        {{"ls_irq", "ls_irq_end", "ls_softirq", "ls_softirq_end"}, 800, nullptr},
        {{"ls_tcp_wait", "ls_tcp_end", "ls_retransmit", "ls_tcp_destroy"},
         300,
         "missing_socket_wait",
         {},
         {"ls_tcp_wait_entry", "ls_tcp_wait_exit", "ls_retransmit", "ls_tcp_destroy"}},
        {{"ls_nv_ioctl", "ls_nv_ioctl_end"}, 100, "missing_nvidia_rm_ioctl"},
        {{"ls_uvm_ioctl", "ls_uvm_ioctl_end", "ls_uvm_fault", "ls_uvm_fault_end"}, 300, "missing_gpu_uvm_fault"},
        {{"ls_klock_begin", "ls_klock_end"}, 300, "missing_kernel_lock_contention"},
        {{"ls_page_wait", "ls_page_wait_end", "ls_page_kill", "ls_page_kill_end", "ls_dirty_pages"},
         300,
         "missing_page_cache_wait",
         {},
         {"ls_folio_wait_entry", "ls_folio_wait_exit", "ls_folio_kill_entry", "ls_folio_kill_exit", "ls_dirty_pages"}},
        {{"ls_uring_submit", "ls_uring_wait", "ls_uring_complete"}, 400, "missing_io_uring_completion"},
        {{"ls_tcp_send", "ls_tcp_send_end", "ls_sock_ready", "ls_epoll_enter", "ls_epoll_exit"},
         400,
         "missing_tcp_send_or_epoll",
         {},
         {"ls_tcp_send_entry", "ls_tcp_send_exit", "ls_sock_ready_entry", "ls_epoll_enter", "ls_epoll_exit"}},
        {{"ls_rdma_verbs"}, 300, "missing_rdma_verbs", rdma_symbols},
}};

CapabilitySet capabilities_for(std::string_view error) {
	CapabilitySet set;
	set.provider = "etrace-linux";
	for (size_t i = 0; i < groups.size(); ++i) {
		auto& cap = set.sources.emplace_back();
		cap.set_name(std::string(names[i]));
		cap.set_unavailable_reason(std::string(error));
		cap.set_version("core/2");
		cap.set_estimated_events_per_second(groups[i].cost);
		if (groups[i].resolves)
			cap.add_resolves(groups[i].resolves);
		if (i == quota_id)
			cap.add_prerequisites(std::string(names[detail]));
		if (i == bio)
			cap.add_prerequisites(std::string(names[block]));
		if (i != sched)
			cap.add_prerequisites(std::string(names[sched]));
	}
	return set;
}

uint64_t monotonic() {
	return std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now().time_since_epoch()).count();
}

std::string library_path(const std::string& proc, uint32_t pid, std::string_view prefix = "libc.so.6",
                         bool exact = true) {
	if (!pid)
		return {};
	auto base = std::filesystem::path(proc) / std::to_string(pid);
	std::ifstream maps(base / "maps");
	std::string line;
	for (unsigned i = 0; i < 16384 && std::getline(maps, line); ++i) {
		auto start = line.find('/');
		if (start == std::string::npos || line.find("r-xp") == std::string::npos)
			continue;
		std::filesystem::path path(line.substr(start));
		const auto fname = path.filename().string();
		const bool matched = exact ? (fname == prefix) : fname.starts_with(prefix);
		if (matched && std::ranges::find(path, "..") == path.end()) {
			return (base / "root" / path.relative_path()).string();
		}
	}
	return {};
}

bool kallsyms_contains(std::initializer_list<std::string_view> required) {
	std::ifstream in("/proc/kallsyms");
	if (!in)
		return false;
	std::set<std::string_view> missing(required.begin(), required.end());
	std::string addr, type, sym, line;
	while (!missing.empty() && std::getline(in, line)) {
		auto sp1 = line.find(' ');
		if (sp1 == std::string::npos || sp1 + 3 >= line.size())
			continue;
		auto sp2 = line.find(' ', sp1 + 1);
		if (sp2 == std::string::npos)
			continue;
		auto end = line.find_first_of(" \t", sp2 + 1);
		std::string_view name(line.data() + sp2 + 1,
		                      (end == std::string::npos ? line.size() : end) - (sp2 + 1));
		missing.erase(name);
	}
	return missing.empty();
}

bool trace_arity(const btf* types, const char* name, unsigned expected) {
	auto id = btf__find_by_name_kind(types, name, BTF_KIND_TYPEDEF);
	if (id < 0)
		return false;
	auto* type = btf__type_by_id(types, id);
	auto* ptr = type ? btf__type_by_id(types, type->type) : nullptr;
	auto* proto = ptr && btf_is_ptr(ptr) ? btf__type_by_id(types, ptr->type) : nullptr;
	return proto && btf_is_func_proto(proto) && btf_vlen(proto) == expected + 1;
}

bool first_pointer(const btf* types, const char* name, std::string_view expected) {
	auto id = btf__find_by_name_kind(types, name, BTF_KIND_FUNC);
	if (id < 0)
		return false;
	auto* fn = btf__type_by_id(types, id);
	auto* proto = fn ? btf__type_by_id(types, fn->type) : nullptr;
	if (!proto || !btf_is_func_proto(proto) || !btf_vlen(proto))
		return false;
	auto* ptr = btf__type_by_id(types, btf_params(proto)->type);
	if (!ptr || !btf_is_ptr(ptr))
		return false;
	auto* arg = btf__type_by_id(types, ptr->type);
	const char* type = arg && btf_is_struct(arg) ? btf__name_by_offset(types, arg->name_off) : nullptr;
	return type && expected == type;
}

class Probes {
public:
	Probes(uint32_t pid, uint64_t map_budget) : pid_(pid), map_budget_(map_budget) {}

	void load(const std::string& proc, CapabilitySet& caps) {
		Btf types(btf__load_vmlinux_btf(), btf__free);
		if (!types)
			throw std::runtime_error("missing_kernel_btf");
		extended_ = trace_arity(types.get(), "btf_trace_sched_switch", 4);
		if (pid_ != LS_SHARED_TARGET) {
			library_ = library_path(proc, pid_, "libc.so.6", true);
			ibverbs_ = library_path(proc, pid_, "libibverbs.so", false);
		}
		for (size_t i = 0; i < groups.size(); ++i)
			trampoline_.set(i, groups[i].trampoline[0] != nullptr);
		Enabled allowed;
		allowed.set();
		auto disable = [&](SourceId id, const char* reason) {
			allowed.reset(id);
			caps.sources[id].set_unavailable_reason(reason);
		};
		const bool has_cookie =
		        libbpf_probe_bpf_helper(BPF_PROG_TYPE_KPROBE, BPF_FUNC_get_attach_cookie, nullptr) == 1;
		if (library_.empty() || !has_cookie) {
			for (size_t i = 0; i < groups.size(); ++i) {
				if (!groups[i].symbols.empty() && i != rdma_id)
					disable(static_cast<SourceId>(i),
					        pid_ ? "missing_pthread_library_or_cookie" : "requires_target_pid");
			}
		}
		if (allowed.test(mutex))
			resolve_uprobes(library_, false, allowed, caps);
		if (ibverbs_.empty() || !has_cookie) {
			disable(rdma_id, pid_ ? "missing_ibverbs_library" : "requires_target_pid");
		} else {
			resolve_uprobes(ibverbs_, true, allowed, caps);
		}
		if (!trace_arity(types.get(), "btf_trace_block_rq_issue", 1) ||
		    !trace_arity(types.get(), "btf_trace_block_rq_requeue", 1) ||
		    !trace_arity(types.get(), "btf_trace_block_rq_complete", 3)) {
			disable(block, "unverified_block_request_abi");
		}
		if (!first_pointer(types.get(), "throttle_cfs_rq", "cfs_rq") ||
		    !first_pointer(types.get(), "unthrottle_cfs_rq", "cfs_rq"))
			disable(quota_id, "missing_cfs_hooks");
		if (!trace_arity(types.get(), "btf_trace_sched_migrate_task", 2) ||
		    !trace_arity(types.get(), "btf_trace_cgroup_attach_task", 4) ||
		    !trace_arity(types.get(), "btf_trace_sched_pi_setprio", 2))
			disable(detail, "unverified_sched_detail_abi");
		if (!first_pointer(types.get(), "handle_mm_fault", "vm_area_struct"))
			disable(fault, "missing_handle_mm_fault");
		if (!first_pointer(types.get(), "do_numa_page", "vm_fault"))
			disable(numa, "missing_do_numa_page");
		if (!first_pointer(types.get(), "submit_bio_wait", "bio") ||
		    !trace_arity(types.get(), "btf_trace_block_bio_complete", 2) ||
		    !trace_arity(types.get(), "btf_trace_block_bio_frontmerge", 1) ||
		    !trace_arity(types.get(), "btf_trace_block_bio_backmerge", 1))
			disable(bio, "unverified_bio_abi");
		if (!first_pointer(types.get(), "sk_wait_data", "sock") ||
		    (!trace_arity(types.get(), "btf_trace_tcp_retransmit_skb", 2) &&
		     !trace_arity(types.get(), "btf_trace_tcp_retransmit_skb", 3)) ||
		    !trace_arity(types.get(), "btf_trace_tcp_destroy_sock", 1))
			disable(tcp, "unverified_socket_abi");
		if (!std::filesystem::exists("/sys/module/nvidia") || !kallsyms_contains({"nvidia_unlocked_ioctl"}))
			disable(nvidia_rm, "missing_nvidia_module");
		const bool has_uvm_parent =
		        kallsyms_contains({"uvm_ioctl", "uvm_parent_gpu_service_replayable_faults"});
		const bool has_uvm_bh =
		        !has_uvm_parent && kallsyms_contains({"uvm_ioctl", "replayable_faults_isr_bottom_half_entry"});
		const bool has_uvm_legacy = !has_uvm_parent && !has_uvm_bh &&
		                            kallsyms_contains({"uvm_ioctl", "uvm_gpu_service_replayable_faults"});
		uvm_fault_sym_ = has_uvm_parent ? "uvm_parent_gpu_service_replayable_faults"
		                 : has_uvm_bh   ? "replayable_faults_isr_bottom_half_entry"
		                                : "uvm_gpu_service_replayable_faults";
		if (!std::filesystem::exists("/sys/module/nvidia_uvm") ||
		    (!has_uvm_parent && !has_uvm_bh && !has_uvm_legacy))
			disable(uvm, "missing_nvidia_uvm");
		if (!trace_arity(types.get(), "btf_trace_contention_begin", 2) ||
		    !trace_arity(types.get(), "btf_trace_contention_end", 2))
			disable(klock, "missing_lock_contention_tracepoint");
		const bool has_folio_wait = first_pointer(types.get(), "folio_wait_bit", "folio") &&
		                            first_pointer(types.get(), "folio_wait_bit_killable", "folio");
		const bool has_page_wait = first_pointer(types.get(), "wait_on_page_bit", "page") &&
		                           first_pointer(types.get(), "wait_on_page_bit_killable", "page");
		const bool has_dirty_tp =
		        btf__find_by_name_kind(types.get(), "btf_trace_balance_dirty_pages", BTF_KIND_TYPEDEF) > 0;
		if (!has_folio_wait)
			trampoline_.reset(pcache);
		folio_wait_sym_ = has_folio_wait ? "folio_wait_bit" : "wait_on_page_bit";
		folio_kill_sym_ = has_folio_wait ? "folio_wait_bit_killable" : "wait_on_page_bit_killable";
		if ((!has_folio_wait && !has_page_wait) || !has_dirty_tp)
			disable(pcache, "unverified_page_cache_abi");
		uring_v2_ = trace_arity(types.get(), "btf_trace_io_uring_submit_req", 1) &&
		            trace_arity(types.get(), "btf_trace_io_uring_complete", 7);
		const bool uring_v1 = trace_arity(types.get(), "btf_trace_io_uring_submit_sqe", 7) &&
		                      trace_arity(types.get(), "btf_trace_io_uring_complete", 4);
		if ((!uring_v2_ && !uring_v1) || !trace_arity(types.get(), "btf_trace_io_uring_cqring_wait", 2))
			disable(uring, "unverified_io_uring_abi");
		if (!first_pointer(types.get(), "sk_stream_wait_memory", "sock") ||
		    !first_pointer(types.get(), "sock_def_readable", "sock"))
			disable(net_io, "unverified_net_epoll_abi");
		if (pid_ == LS_SHARED_TARGET) {
			const auto supported = shareable();
			for (size_t i = 1; i < groups.size(); ++i)
				if (!supported.test(i))
					disable(static_cast<SourceId>(i), "requires_dedicated_linux_source");
		}
		if (!try_load(allowed).empty()) {
			Enabled verified;
			verified.set(sched);
			if (auto error = try_load(verified, sched); !error.empty())
				throw std::runtime_error("scheduler_" + error);
			for (size_t i = 1; i < groups.size(); ++i) {
				if (!allowed.test(i))
					continue;
				auto trial = verified;
				auto error = try_load(trial.set(i), i);
				if (!error.empty() && trampoline_.test(i)) {
					trampoline_.reset(i);
					error = try_load(trial, i);
				}
				if (error.empty()) {
					verified = trial;
				} else {
					caps.sources[i].set_unavailable_reason(std::move(error));
				}
			}
			allowed = verified;
		}
		// A kernel can verify a trampoline program and still be unable to
		// attach it; those groups are retried with their kprobes.
		Enabled fallback;
		for (size_t i = 1; i < groups.size(); ++i) {
			if (!allowed.test(i) || !trampoline_.test(i))
				continue;
			try {
				attach(i);
			} catch (const std::runtime_error&) {
				fallback.set(i);
			}
		}
		if (fallback.any()) {
			trampoline_ &= ~fallback;
			if (auto error = try_load(allowed); !error.empty()) {
				allowed &= ~fallback;
				for (size_t i = 0; i < groups.size(); ++i)
					if (fallback.test(i))
						caps.sources[i].set_unavailable_reason(error);
				if (auto again = try_load(allowed); !again.empty())
					throw std::runtime_error("scheduler_" + again);
			}
		}
		for (size_t i = 0; i < groups.size(); ++i)
			if (allowed.test(i) && trampoline_.test(i))
				caps.sources[i].set_version(caps.sources[i].version() + ";fentry");
		control_ = map_fd("control");
		if (pid_ == LS_SHARED_TARGET) {
			targets = map_fd("targets");
			losses = map_fd("target_losses");
		} else {
			losses = map_fd("losses");
		}
		records[0] = map_fd("records");
		records[1] = map_fd("records_1");
		records[2] = map_fd("records_2");
		records[3] = map_fd("records_3");
		bpf_map* map;
		const auto cpus = std::max(libbpf_num_possible_cpus(), 1);
		bpf_object__for_each_map(map, object_.get()) {
			const uint64_t entries = bpf_map__max_entries(map);
			const auto type = bpf_map__type(map);
			if (type == BPF_MAP_TYPE_RINGBUF) {
				payload_bytes_ += entries;
			} else {
				const uint64_t copies = type == BPF_MAP_TYPE_PERCPU_ARRAY ? cpus : 1;
				payload_bytes_ +=
				        entries * (bpf_map__key_size(map) + copies * bpf_map__value_size(map));
			}
		}
		for (size_t i = 0; i < groups.size(); ++i) {
			auto& cap = caps.sources[i];
			if (allowed.test(i)) {
				try {
					auto trial = attach(i);
					if (i == sched)
						links_[sched] = std::move(trial);
					cap.set_configurable(i != sched);
					cap.set_active(i == sched);
				} catch (const std::runtime_error& e) {
					if (i == sched)
						throw;
					cap.set_unavailable_reason(e.what());
				}
			}
			if (pid_ != LS_SHARED_TARGET && i == quota_id && access("/sys/fs/cgroup/cpu.stat", R_OK) == 0) {
				if (!cap.configurable()) {
					stat_only_ = true;
					cap.set_configurable(true);
					cap.set_version("cpu.stat/2;no-cfs-hook");
					cap.clear_resolves();
					cap.clear_unavailable_reason();
				}
			}
		}
		publish(1, {});
	}

	void configure(Enabled selected, uint64_t revision, Clock::time_point expires) {
		std::array<Links, names.size()> pending;
		for (size_t i = 1; i < groups.size(); ++i) {
			if (selected.test(i) && links_[i].empty() && !(i == quota_id && stat_only_)) {
				pending[i] = attach(i);
			}
		}
		if (pid_ != LS_SHARED_TARGET)
			publish(revision, selected, expires);
		for (size_t i = 1; i < groups.size(); ++i) {
			if (!pending[i].empty())
				links_[i] = std::move(pending[i]);
		}
		trim(selected);
	}

	void trim(Enabled selected) noexcept {
		for (size_t i = 1; i < groups.size(); ++i)
			if (!selected.test(i))
				links_[i].clear();
	}

	void detach() noexcept {
		for (auto& group : links_)
			group.clear();
	}

	std::map<std::string, ProgramTimings> program_timings() const {
		std::map<std::string, ProgramTimings> samples;
		unsigned stats = 0;
		if (!(std::ifstream("/proc/sys/kernel/bpf_stats_enabled") >> stats) || !stats)
			return samples;
		for (size_t i = 0; i < groups.size(); ++i) {
			ProgramTimings sample;
			for (auto* name : programs_of(i)) {
				if (!name)
					break;
				auto* program = bpf_object__find_program_by_name(object_.get(), program_name(name));
				const auto fd = program ? bpf_program__fd(program) : -1;
				bpf_prog_info info{};
				uint32_t size = sizeof(info);
				if (fd < 0 || bpf_prog_get_info_by_fd(fd, &info, &size) ||
				    size < offsetof(bpf_prog_info, run_cnt) + sizeof(info.run_cnt) || !info.id ||
				    !sample.programs
				             .emplace(info.id, ProgramTimings::Counter{info.run_cnt, info.run_time_ns})
				             .second) {
					sample.programs.clear();
					break;
				}
			}
			if (!sample.programs.empty()) {
				sample.sample_ns = monotonic();
				samples.emplace(names[i], std::move(sample));
			}
		}
		return samples;
	}

	Usage usage(ring_buffer* ring) const {
		Usage out;
		out.map_bytes = payload_bytes_;
		for (size_t i = 0; i < records.size(); ++i) {
			if (auto* buffer = ring_buffer__ring(ring, i); buffer && ring__size(buffer)) {
				auto bytes = ring__avail_data_size(buffer);
				out.ring_saturation =
				        std::max(out.ring_saturation,
				                 std::min(1.0, static_cast<double>(bytes) / ring__size(buffer)));
			}
		}
		out.sample_ns = monotonic();
		unsigned stats = 0;
		if (!(std::ifstream("/proc/sys/kernel/bpf_stats_enabled") >> stats) || !stats)
			return out;
		bpf_program* program;
		bpf_object__for_each_program(program, object_.get()) {
			const int fd = bpf_program__fd(program);
			if (fd < 0)
				continue;
			bpf_prog_info info{};
			uint32_t size = sizeof(info);
			if (bpf_prog_get_info_by_fd(fd, &info, &size) ||
			    size < offsetof(bpf_prog_info, run_cnt) + sizeof(info.run_cnt) ||
			    info.run_time_ns > UINT64_MAX - out.bpf_runtime_ns) {
				out.bpf_runtime_known = false;
				return out;
			}
			out.bpf_runtime_known |= info.run_cnt > 0;
			out.bpf_runtime_ns += info.run_time_ns;
		}
		return out;
	}

	Ring open_ring(ring_buffer_sample_fn sample, void* context) const {
		Ring ring(ring_buffer__new(records[0], sample, context, nullptr), ring_buffer__free);
		if (!ring)
			throw std::runtime_error("linux_ring_buffer_create_failed");
		for (size_t i = 1; i < records.size(); ++i)
			if (ring_buffer__add(ring.get(), records[i], sample, context) != 0)
				throw std::runtime_error("linux_ring_buffer_add_failed");
		return ring;
	}

	int poll(ring_buffer* ring, unsigned& chunk) const {
		chunk = 0;
		int rc = ring_buffer__poll(ring, 50);
		if (rc < 0 && rc != -EINTR && rc != -EAGAIN)
			throw std::runtime_error("linux_ring_poll_failed");
		for (size_t i = 0; i < records.size(); ++i) {
			if (auto* shard = ring_buffer__ring(ring, i); shard && ring__avail_data_size(shard) > 0) {
				chunk = 0;
				int src = ring__consume(shard);
				if (src < 0 && src != -EINTR && src != -EAGAIN)
					throw std::runtime_error("linux_ring_poll_failed");
			}
		}
		return rc;
	}

	std::array<int, 4> records{-1, -1, -1, -1};
	int losses = -1;
	int targets = -1;

private:
	struct Uprobe {
		const char* symbol;
		unsigned kind;
		uint64_t offset;
	};

	void resolve_uprobes(const std::string& lib_path, bool rdma_only, Enabled& allowed, CapabilitySet& caps) {
		try {
			const auto library = symbol::ElfFile::open(lib_path);
			for (size_t i = 0; i < groups.size(); ++i) {
				if (groups[i].symbols.empty() || (i == rdma_id) != rdma_only)
					continue;
				auto& probes = uprobes_[i];
				for (auto [name, kind] : groups[i].symbols) {
					auto offset = library->function_offset(name);
					if (!offset && i == rdma_id && std::string_view(name) == "ibv_reg_mr") {
						offset = library->function_offset("ibv_reg_mr_iova2");
					}
					if (!offset) {
						allowed.reset(i);
						caps.sources[i].set_unavailable_reason(
						        std::format("unresolved_{}_export", name));
						break;
					}
					probes.push_back({name, kind, *offset});
				}
				if (!allowed.test(i) || probes.empty())
					continue;
				if (i == spinlock) {
					const auto init = std::ranges::find(probes, LS_SPIN_INIT, &Uprobe::kind);
					const auto unlock = std::ranges::find(probes, LS_SPIN_UNLOCK, &Uprobe::kind);
					// glibc can implement init and unlock with the same store instruction.
					if (init != probes.end() && unlock != probes.end() &&
					    init->offset == unlock->offset) {
						std::erase_if(probes,
						              [](const auto& p) { return p.kind != LS_SPIN_LOCK; });
						caps.sources[i].set_version("core/2;spin-acquire-only");
						caps.sources[i].clear_resolves();
					}
				}
				std::set<uint64_t> offsets;
				for (const auto& probe : probes) {
					if (!offsets.insert(probe.offset).second) {
						allowed.reset(i);
						caps.sources[i].set_unavailable_reason("ambiguous_pthread_alias");
						break;
					}
				}
			}
		} catch (const Error&) {
			for (size_t i = 0; i < groups.size(); ++i) {
				if (!groups[i].symbols.empty() && (i == rdma_id) == rdma_only) {
					allowed.reset(i);
					caps.sources[i].set_unavailable_reason(rdma_only ? "invalid_ibverbs_elf"
					                                                 : "invalid_pthread_elf");
				}
			}
		}
	}

	const char* program_name(const char* name) const {
		std::string_view sv(name);
		if (sv == "ls_switch")
			return extended_ ? "ls_switch_ext" : "ls_switch";
		if (sv == "ls_uring_submit")
			return uring_v2_ ? "ls_uring_submit_req" : "ls_uring_submit_sqe";
		if (sv == "ls_uring_complete")
			return uring_v2_ ? "ls_uring_complete_v2" : "ls_uring_complete_v1";
		return name;
	}

	const std::array<const char*, 7>& programs_of(size_t group) const {
		return trampoline_.test(group) ? groups[group].trampoline : groups[group].programs;
	}

	using VerifierLog = std::array<char, 64 * 1024>;

	std::string try_load(Enabled allowed, size_t focus = names.size()) {
		std::vector<VerifierLog> logs;
		const auto elf = objects::linux_core;
		Object candidate(bpf_object__open_mem(elf.data(), elf.size(), nullptr), bpf_object__close);
		if (!candidate)
			throw std::runtime_error("invalid_linux_core_object");
		for (const char* alt : {extended_ ? "ls_switch" : "ls_switch_ext",
		                        uring_v2_ ? "ls_uring_submit_sqe" : "ls_uring_submit_req",
		                        uring_v2_ ? "ls_uring_complete_v1" : "ls_uring_complete_v2"}) {
			auto* unused = bpf_object__find_program_by_name(candidate.get(), alt);
			if (!unused || bpf_program__set_autoload(unused, false))
				throw std::runtime_error("missing_switch_program");
		}
		std::set<std::string_view> selected;
		for (size_t i = 0; i < groups.size(); ++i) {
			if (!allowed.test(i))
				continue;
			for (auto* name : programs_of(i)) {
				if (!name)
					break;
				selected.insert(name);
			}
		}
		for (const auto& group : groups) {
			for (const auto* list : {&group.programs, &group.trampoline}) {
				for (auto* name : *list) {
					if (!name)
						break;
					if (selected.contains(name))
						continue;
					auto* p = bpf_object__find_program_by_name(candidate.get(), program_name(name));
					if (!p || bpf_program__set_autoload(p, false))
						throw std::runtime_error("missing_bpf_program");
				}
			}
		}
		if (focus < groups.size()) {
			logs.reserve(programs_of(focus).size());
			for (auto* name : programs_of(focus)) {
				if (!name)
					break;
				name = program_name(name);
				auto* program = bpf_object__find_program_by_name(candidate.get(), name);
				auto& log = logs.emplace_back();
				if (!program || bpf_program__set_log_buf(program, log.data(), log.size()))
					throw std::runtime_error("invalid_bpf_verifier_log");
			}
		}
		if (map_budget_)
			offcpu::fit_map_budget(candidate.get(), map_budget_);
		if (int rc = bpf_object__load(candidate.get())) {
			for (size_t i = 0; i < logs.size(); ++i) {
				if (!logs[i][0])
					continue;
				const std::string_view log(logs[i].data(), strnlen(logs[i].data(), logs[i].size()));
				const auto* name = program_name(programs_of(focus)[i]);
				const auto reason =
				        log.find("invalid indirect read from stack") != std::string_view::npos
				                ? "invalid_stack_read"
				                : "rejected";
				return std::format("bpf_verifier_{}_{}_errno_{}", name, reason, -rc);
			}
			return std::format("bpf_load_errno_{}", -rc);
		}
		object_ = std::move(candidate);
		verifier_logs_ = std::move(logs);
		return {};
	}

	int map_fd(const char* name) const {
		auto fd = bpf_object__find_map_fd_by_name(object_.get(), name);
		if (fd < 0)
			throw std::runtime_error(std::format("missing_map_{}", name));
		return fd;
	}

	Links attach(size_t index) const {
		Links links;
		auto add = [&](bpf_link* raw, const char* name) {
			if (!raw)
				throw std::runtime_error(std::format("attach_{}_errno_{}", name, errno));
			links.push_back(Link(raw, bpf_link__destroy));
		};
		for (auto* name : programs_of(index)) {
			if (!name)
				break;
			name = program_name(name);
			auto* program = bpf_object__find_program_by_name(object_.get(), name);
			if (!program)
				throw std::runtime_error("missing_bpf_program");
			if (groups[index].symbols.empty()) {
				std::string_view pname(name);
				if (pname == "ls_page_wait") {
					add(bpf_program__attach_kprobe(program, false, folio_wait_sym_), name);
				} else if (pname == "ls_page_wait_end") {
					add(bpf_program__attach_kprobe(program, true, folio_wait_sym_), name);
				} else if (pname == "ls_page_kill") {
					add(bpf_program__attach_kprobe(program, false, folio_kill_sym_), name);
				} else if (pname == "ls_page_kill_end") {
					add(bpf_program__attach_kprobe(program, true, folio_kill_sym_), name);
				} else if (pname == "ls_uvm_fault") {
					add(bpf_program__attach_kprobe(program, false, uvm_fault_sym_), name);
				} else if (pname == "ls_uvm_fault_end") {
					add(bpf_program__attach_kprobe(program, true, uvm_fault_sym_), name);
				} else {
					add(bpf_program__attach(program), name);
				}
				continue;
			}
			const auto& target_lib = index == rdma_id ? ibverbs_ : library_;
			for (auto [symbol, kind, offset] : uprobes_[index]) {
				for (bool ret : {false, true}) {
					bpf_uprobe_opts options{};
					options.sz = sizeof(options);
					options.retprobe = ret;
					options.bpf_cookie = kind + ret;
					add(bpf_program__attach_uprobe_opts(program, pid_, target_lib.c_str(), offset,
					                                    &options),
					    symbol);
				}
			}
		}
		return links;
	}

	void publish(uint64_t revision, Enabled selected, Clock::time_point expires = Clock::time_point::max()) {
		uint32_t key = 0;
		linux_config config{pid_, pid_ ? 0U : static_cast<uint32_t>(getpid()), revision};
		if (expires != Clock::time_point::max()) {
			const auto remaining =
			        std::chrono::duration_cast<std::chrono::nanoseconds>(expires - Clock::now());
			if (remaining <= 0ns)
				throw std::runtime_error("linux_grant_expired");
			config.deep_until_ns =
			        std::chrono::duration_cast<std::chrono::nanoseconds>(expires.time_since_epoch())
			                .count();
		}
		if (selected.test(detail)) {
			config.flags |= LS_DETAIL;
			if (selected.test(quota_id) && !stat_only_)
				config.flags |= LS_HIERARCHY;
		}
		if (bpf_map_update_elem(control_, &key, &config, BPF_ANY))
			throw std::runtime_error("bpf_control_failed");
		linux_config readback{};
		if (bpf_map_lookup_elem(control_, &key, &readback) || readback.target != config.target ||
		    readback.flags != config.flags || readback.revision != revision ||
		    readback.exclude != config.exclude || readback.deep_until_ns != config.deep_until_ns)
			throw std::runtime_error("bpf_control_readback_failed");
	}

	uint32_t pid_;
	uint64_t map_budget_;
	uint64_t payload_bytes_ = 0;
	int control_ = -1;
	bool stat_only_ = false;
	bool extended_ = false;
	bool uring_v2_ = false;
	const char* folio_wait_sym_ = "folio_wait_bit";
	const char* folio_kill_sym_ = "folio_wait_bit_killable";
	const char* uvm_fault_sym_ = "replayable_faults_isr_bottom_half_entry";
	// Groups that use their trampoline programs instead of kprobes.
	Enabled trampoline_;
	std::string library_;
	std::string ibverbs_;
	std::array<std::vector<Uprobe>, names.size()> uprobes_;
	std::vector<VerifierLog> verifier_logs_;
	Object object_{nullptr, bpf_object__close};
	std::array<Links, names.size()> links_;
};

struct Policy {
	Enabled enabled{1};
	uint64_t revision = 1;
	uint64_t epoch = 0;
	uint32_t limit = 0;
	Clock::time_point expires = Clock::time_point::max();
};

}  // namespace

bool ProbePool::compatible(std::span<const std::string> probes) {
	const auto supported = shareable();
	return std::ranges::all_of(probes, [&](const auto& name) {
		const auto it = std::ranges::find(names, name);
		return it != names.end() && supported.test(it - names.begin());
	});
}

struct ProbePool::Attachment {
	Attachment(const causality::SourceConfig& cfg, uint64_t budget)
	    : host(cfg.host_id), root(cfg.proc_root), map_budget(budget), probes(LS_SHARED_TARGET, budget) {
		probes.load(root, caps);
		ring = probes.open_ring(sample, this);
		measured = probes.usage(ring.get());
		worker = std::jthread([this](std::stop_token stop) { run(stop); });
	}

	std::shared_ptr<TargetInbox> subscribe(uint32_t pid) {
		std::lock_guard lock(writer);
		if (failed)
			throw std::runtime_error("shared_linux_poll_failed");
		auto inbox = table.prepare(pid);
		uint64_t zero = 0;
		if (bpf_map_update_elem(probes.losses, &inbox->generation, &zero, BPF_NOEXIST))
			throw std::runtime_error("linux_target_losses_failed");
		table.publish(inbox);
		try {
			Policy initial;
			initial.revision |= uint64_t{inbox->generation} << 32;
			replace(*inbox, initial, true);
		} catch (...) {
			table.withdraw(*inbox);
			if (bpf_map_delete_elem(probes.losses, &inbox->generation))
				failed = true;
			throw;
		}
		++subscribers;
		return inbox;
	}

	void configure(const TargetInbox& inbox, const Policy& next) {
		std::lock_guard lock(writer);
		if (failed || (next.revision >> 32) != inbox.generation)
			throw std::runtime_error("invalid_shared_linux_generation");
		replace(inbox, next, false);
	}

	void unsubscribe(const TargetInbox& inbox) noexcept {
		std::lock_guard lock(writer);
		table.withdraw(inbox);
		if (bpf_map_delete_elem(probes.targets, &inbox.pid))
			failed = true;
		if (bpf_map_delete_elem(probes.losses, &inbox.generation))
			failed = true;
		policies[inbox.generation % LS_MAX_TARGETS].reset();
		probes.trim(required());
		--subscribers;
	}

	Usage usage() const {
		std::lock_guard lock(metrics);
		return measured;
	}

	const std::string host, root;
	const uint64_t map_budget;
	CapabilitySet caps = capabilities_for("");
	Probes probes;
	std::atomic<size_t> subscribers = 0;
	std::atomic<bool> failed = false;

private:
	Enabled required() const {
		Enabled result;
		for (const auto& policy : policies)
			result |= policy;
		return result;
	}

	void replace(const TargetInbox& inbox, const Policy& next, bool first) {
		static_assert(LS_KIND_LIMIT <= 128);
		linux_target config{};
		config.revision = next.revision;
		if (next.enabled.test(detail))
			config.flags = LS_DETAIL;
		if (next.expires != Clock::time_point::max()) {
			if (next.expires <= Clock::now())
				throw std::runtime_error("linux_grant_expired");
			config.deep_until_ns =
			        std::chrono::duration_cast<std::chrono::nanoseconds>(next.expires.time_since_epoch())
			                .count();
		}
		for (unsigned kind = LS_IN; kind < LS_KIND_LIMIT; ++kind)
			if (next.enabled.test(source_id(kind)))
				config.kinds[kind / 64] |= uint64_t{1} << (kind % 64);
		const auto previous = required();
		probes.configure(previous | next.enabled, 0, {});
		if (bpf_map_update_elem(probes.targets, &inbox.pid, &config, first ? BPF_NOEXIST : BPF_EXIST)) {
			probes.trim(previous);
			throw std::runtime_error("linux_target_update_failed");
		}
		linux_target check{};
		if (bpf_map_lookup_elem(probes.targets, &inbox.pid, &check) ||
		    std::memcmp(&check, &config, sizeof(config))) {
			if (first) {
				if (bpf_map_delete_elem(probes.targets, &inbox.pid))
					failed = true;
			} else {
				failed = true;
			}
			probes.trim(previous);
			throw std::runtime_error("linux_target_readback_failed");
		}
		policies[inbox.generation % LS_MAX_TARGETS] = next.enabled;
		probes.trim(required());
	}

	static int sample(void* context, void* ptr, size_t len) noexcept {
		if (len != sizeof(linux_record))
			return -EPROTO;
		try {
			auto& self = *static_cast<Attachment*>(context);
			linux_record record;
			std::memcpy(&record, ptr, len);
			self.table.route(record);
			return ++self.chunk >= 2048 ? -EAGAIN : 0;
		} catch (...) {
			return -EIO;
		}
	}

	void run(std::stop_token stop) noexcept {
		try {
			auto next = Clock::now();
			while (!stop.stop_requested() && !failed) {
				probes.poll(ring.get(), chunk);
				if (Clock::now() >= next) {
					auto snapshot = probes.usage(ring.get());
					next = Clock::now() + 250ms;
					std::lock_guard lock(metrics);
					measured = snapshot;
				}
			}
		} catch (...) {
			failed = true;
		}
	}

	std::mutex writer;
	std::array<Enabled, LS_MAX_TARGETS> policies{};
	TargetTable table;
	mutable std::mutex metrics;
	Usage measured;
	Ring ring{nullptr, ring_buffer__free};
	unsigned chunk = 0;
	std::jthread worker;
};

std::shared_ptr<ProbePool::Attachment> ProbePool::acquire(const causality::SourceConfig& cfg, uint64_t map_budget) {
	{
		std::lock_guard lock(mutex_);
		if (auto active = active_.lock()) {
			if (active->host != cfg.host_id || active->root != cfg.proc_root ||
			    active->map_budget != map_budget)
				throw std::runtime_error("incompatible_linux_source");
			return active;
		}
		if (loading_)
			throw std::runtime_error("shared_linux_source_starting");
		loading_ = true;
	}
	try {
		auto next = std::make_shared<Attachment>(cfg, map_budget);
		std::lock_guard lock(mutex_);
		active_ = next;
		loading_ = false;
		return next;
	} catch (...) {
		std::lock_guard lock(mutex_);
		loading_ = false;
		throw;
	}
}

size_t ProbePool::subscribers() const {
	std::lock_guard lock(mutex_);
	const auto active = active_.lock();
	return active ? active->subscribers.load() : 0;
}

struct Source::Runtime {
	Runtime(uint32_t pid, const causality::SourceConfig& cfg, causality::IEventSink& sink, uint64_t map_budget,
	        const std::shared_ptr<ProbePool>& pool)
	    : target(pid),
	      baseline(cfg.max_events_per_second),
	      probes(pid, map_budget),
	      decoder(cfg, sink),
	      sampler(cfg.proc_root) {
		policy.limit = baseline;
		if (target)
			decoder.membership(sampler.membership(target));
		if (pool) {
			batch.reserve(8192 + TargetInbox::capacity);
			shared = pool->acquire(cfg, map_budget);
			usage = shared->usage();
			caps = shared->caps;
			inbox = shared->subscribe(pid);
			policy.revision |= uint64_t{inbox->generation} << 32;
			current.revision = policy.revision;
			return;
		}
		probes.load(cfg.proc_root, caps);
		ring = probes.open_ring(sample, this);
		batch.reserve(512);
		usage = probes.usage(ring.get());
	}

	~Runtime() {
		if (inbox)
			shared->unsubscribe(*inbox);
	}

	Status configure(const causality::ProbePolicy& change) {
		std::lock_guard lock(mu);
		if (closing)
			return Status::Unavailable("linux source stopped");
		if (!change.max_events_per_second ||
		    (!change.enabled_sources.empty() && (!change.ttl_seconds || change.ttl_seconds > 300))) {
			return Status::Invalid("invalid linux probe budget or TTL");
		}
		if (change.policy_epoch <= policy.epoch)
			return Status::Conflict("stale linux policy");
		if (change.enabled_sources.size() > names.size())
			return Status::Invalid("too many linux probes");
		Policy next;
		next.revision = policy.revision + 1;
		next.epoch = change.policy_epoch;
		next.limit = std::min(change.max_events_per_second, baseline);
		for (const auto& name : change.enabled_sources) {
			if (name == sync_alias) {
				for (auto id : sync_groups)
					next.enabled.set(id);
				continue;
			}
			auto it = std::ranges::find(names, name);
			if (it == names.end())
				return Status::Invalid("unknown linux probe");
			next.enabled.set(it - names.begin());
		}
		for (size_t id = 1; id < names.size(); ++id) {
			if (next.enabled.test(id) && !caps.sources[id].configurable())
				return Status::Unavailable(caps.sources[id].unavailable_reason());
		}
		if (next.enabled.count() > 1)
			next.expires =
			        std::min(grant_deadline, Clock::now() + std::chrono::seconds(change.ttl_seconds));
		try {
			apply(next);
			return Status::Ok();
		} catch (const std::exception& e) {
			return Status::Unavailable(e.what());
		}
	}

	void apply(const Policy& next) {
		if (shared)
			shared->configure(*inbox, next);
		else
			probes.configure(next.enabled, next.revision, next.expires);
		policy = next;
		for (size_t i = 0; i < names.size(); ++i)
			caps.sources[i].set_active(next.enabled.test(i));
	}

	static int sample(void* context, void* ptr, size_t len) noexcept {
		auto& self = *static_cast<Runtime*>(context);
		if (len != sizeof(linux_record))
			return -EPROTO;
		try {
			linux_record record;
			std::memcpy(&record, ptr, len);
			self.batch.push_back(record);
			if (++self.chunk >= 2048)
				return -EAGAIN;
			return 0;
		} catch (...) {
			return -EIO;
		}
	}

	void drain_batch(bool flush_all = false) {
		if (batch.empty())
			return;
		if (batch.size() > 1) {
			std::ranges::stable_sort(
			        batch, [](const linux_record& a, const linux_record& b) { return a.ts < b.ts; });
		}
		if (flush_all) {
			for (const auto& record : batch)
				dispatch(record);
			batch.clear();
			return;
		}
		const uint64_t now_ts = monotonic();
		const uint64_t cutoff = now_ts > 5000000ULL ? now_ts - 5000000ULL : 0;
		size_t n = 0;
		const size_t min_drain = batch.size() > 8192 ? batch.size() - 8192 : 0;
		while (n < batch.size() && (n < min_drain || batch[n].ts <= cutoff)) {
			dispatch(batch[n]);
			++n;
		}
		if (n > 0)
			batch.erase(batch.begin(), batch.begin() + static_cast<std::ptrdiff_t>(n));
	}

	void adopt_policy() {
		current = policy;
		decoder.configure(current.epoch, std::min(current.limit, delivery_cap));
		pids.clear();
		cgroups.clear();
	}

	void dispatch(const linux_record& r) {
		if (r.drops > observed) {
			decoder.lost(r.ts, r.drops - observed, "linux_ring_overflow");
			observed = r.drops;
		}
		if (r.revision != current.revision) {
			std::lock_guard lock(mu);
			if (r.revision != policy.revision)
				return;
			adopt_policy();
		}
		if (r.kind < LS_IN || r.kind >= LS_KIND_LIMIT || !current.enabled.test(source_id(r.kind)))
			return;
		if (current.enabled.test(quota_id)) {
			if (r.tgid && pids.size() < 32)
				pids.insert(r.tgid);
			if (r.kind <= LS_EXIT && r.cgroup) {
				if (cgroups.size() < 256)
					cgroups.insert(r.cgroup);
				for (auto group : r.ancestors)
					if (group && cgroups.size() < 256)
						cgroups.insert(group);
			}
			if (source_id(r.kind) == quota_id && target && !cgroups.contains(r.cgroup))
				return;
		}
		decoder.consume(r);
	}

	void check_losses() {
		uint32_t key = inbox ? inbox->generation : 0;
		uint64_t losses = 0;
		if (bpf_map_lookup_elem(shared ? shared->probes.losses : probes.losses, &key, &losses))
			throw std::runtime_error("linux_loss_read_failed");
		if (losses > observed) {
			decoder.lost(monotonic(), losses - observed, "linux_ring_overflow");
			observed = losses;
		}
	}

	void run(std::stop_token stop) noexcept {
		try {
			auto sample_at = Clock::now();
			auto usage_at = sample_at;
			while (!stop.stop_requested()) {
				if (Clock::now() >= usage_at) {
					auto snapshot = shared ? shared->usage() : probes.usage(ring.get());
					usage_at = Clock::now() + 250ms;
					std::lock_guard lock(mu);
					usage = snapshot;
				}
				if (const auto next = requested_cap.load(); next != delivery_cap) {
					delivery_cap = next;
					decoder.configure(current.epoch, std::min(current.limit, delivery_cap));
				}
				int rc = poll(stop);
				drain_batch(false);
				const auto now = Clock::now();
				{
					std::lock_guard lock(mu);
					if (!closing && now >= policy.expires) {
						Policy base;
						base.revision = policy.revision + 1;
						base.epoch = policy.epoch;
						base.limit = baseline;
						apply(base);
					}
					if (policy.revision != current.revision) {
						if (rc != 0)
							continue;
						drain_batch(true);
						adopt_policy();
					}
				}
				if (now < sample_at)
					continue;
				sample_at = now + 1s;
				if (target)
					decoder.membership(sampler.membership(target));
				if (current.enabled.test(quota_id)) {
					if (target)
						pids.insert(target);
					for (auto pid : pids) {
						if (stop.stop_requested())
							break;
						for (const auto& sample : sampler.poll(pid, monotonic()))
							decoder.quota(sample);
					}
					pids.clear();
				}
				if (rc == 0)
					check_losses();
				decoder.lost(monotonic(), 0, {});
			}
			if (inbox)
				poll(stop);
			for (unsigned i = 0; !inbox && i < 128; ++i) {
				chunk = 0;
				int rc = ring_buffer__consume(ring.get());
				drain_batch(true);
				if (rc == -EAGAIN)
					continue;
				if (rc < 0)
					throw std::runtime_error("linux_ring_drain_failed");
				break;
			}
			drain_batch(true);
			check_losses();
			decoder.lost(monotonic(), 0, {});
		} catch (...) {
			{
				std::lock_guard lock(mu);
				closing = true;
				probes.detach();
				for (auto& cap : caps.sources) {
					cap.set_active(false);
					cap.set_configurable(false);
					cap.set_unavailable_reason("linux_poll_failed");
				}
			}
			try {
				decoder.lost(monotonic(), 1, "linux_poll_failed");
			} catch (...) {
				std::lock_guard lock(mu);
				for (auto& cap : caps.sources)
					cap.set_unavailable_reason("linux_poll_and_sink_failed");
			}
		}
	}

	int poll(std::stop_token stop) {
		if (inbox) {
			if (shared->failed)
				throw std::runtime_error("shared_linux_poll_failed");
			int count = static_cast<int>(inbox->drain(stop, batch));
			if (auto lost = inbox->lost())
				decoder.lost(monotonic(), lost, "linux_target_queue_overflow");
			return count;
		}
		return probes.poll(ring.get(), chunk);
	}

	uint32_t target;
	uint32_t baseline;
	std::mutex mu;
	CapabilitySet caps = capabilities_for("");
	Probes probes;
	std::shared_ptr<ProbePool::Attachment> shared;
	std::shared_ptr<TargetInbox> inbox;
	Decoder decoder;
	QuotaSampler sampler;
	Ring ring{nullptr, ring_buffer__free};
	Usage usage;
	Policy policy, current;
	Clock::time_point grant_deadline = Clock::time_point::max();
	std::atomic<uint32_t> requested_cap{UINT32_MAX};
	uint32_t delivery_cap = UINT32_MAX;
	uint64_t observed = 0;
	unsigned chunk = 0;
	std::vector<linux_record> batch;
	std::set<uint32_t> pids;
	std::set<uint64_t> cgroups;
	std::atomic<bool> closing = false;
	std::jthread worker;
};

Source::Source(uint32_t target_pid, uint64_t map_budget, std::shared_ptr<ProbePool> pool)
    : target_pid_(target_pid),
      map_budget_(map_budget),
      pool_(std::move(pool)),
      inactive_(capabilities_for("not_started")) {}
Source::~Source() {
	stop();
}

bool Source::healthy() const {
	std::lock_guard lock(mutex_);
	return runtime_ && !runtime_->closing && !(runtime_->shared && runtime_->shared->failed);
}

void Source::grant_deadline(Clock::time_point deadline) {
	std::lock_guard lock(mutex_);
	if (runtime_) {
		std::lock_guard guard(runtime_->mu);
		runtime_->grant_deadline = deadline;
	}
}

causality::CapabilitySet Source::capabilities() const {
	std::lock_guard lock(mutex_);
	if (!runtime_)
		return inactive_;
	std::lock_guard guard(runtime_->mu);
	return runtime_->caps;
}

std::optional<uint64_t> ProgramTimings::cpu_ppm(const ProgramTimings& previous) const {
	if (!previous.sample_ns || sample_ns <= previous.sample_ns || programs.empty() ||
	    programs.size() != previous.programs.size())
		return {};
	__uint128_t total = 0;
	for (const auto& [id, now] : programs) {
		auto old = previous.programs.find(id);
		if (old == previous.programs.end() || now.runs < old->second.runs ||
		    now.runtime_ns < old->second.runtime_ns ||
		    (now.runs == old->second.runs && now.runtime_ns != old->second.runtime_ns))
			return {};
		total += now.runtime_ns - old->second.runtime_ns;
	}
	const auto ppm = total * 1000000 / (sample_ns - previous.sample_ns);
	if (ppm > UINT64_MAX)
		return {};
	return static_cast<uint64_t>(ppm);
}

std::map<std::string, ProgramTimings> Source::program_timings() const {
	std::shared_ptr<Runtime> runtime;
	{
		std::lock_guard lock(mutex_);
		runtime = runtime_;
	}
	if (!runtime || runtime->shared)
		return {};
	return runtime->probes.program_timings();
}

std::optional<double> Usage::runtime_ratio(const Usage& previous) const {
	if (!previous.bpf_runtime_known || !bpf_runtime_known || sample_ns <= previous.sample_ns ||
	    bpf_runtime_ns < previous.bpf_runtime_ns)
		return {};
	return static_cast<double>(bpf_runtime_ns - previous.bpf_runtime_ns) / (sample_ns - previous.sample_ns);
}

void Source::delivery_limit(uint32_t events_per_second) {
	std::lock_guard lock(mutex_);
	if (runtime_)
		runtime_->requested_cap.store(events_per_second ? events_per_second : UINT32_MAX);
}

Usage Source::usage() const {
	std::lock_guard lock(mutex_);
	if (!runtime_)
		return {};
	std::lock_guard guard(runtime_->mu);
	return runtime_->usage;
}

Status Source::start(const causality::SourceConfig& cfg, causality::IEventSink& sink) {
	if (cfg.host_id.empty() || cfg.host_id.size() > 256 || cfg.job_id.empty() || cfg.job_id.size() > 256 ||
	    !cfg.max_events_per_second || target_pid_ > INT32_MAX || (pool_ && !target_pid_)) {
		return Status::Invalid("invalid linux source configuration");
	}
	std::lock_guard lifecycle(lifecycle_);
	{
		std::lock_guard lock(mutex_);
		if (runtime_)
			return Status::Conflict("linux source already started");
	}
	try {
		auto next = std::make_shared<Runtime>(target_pid_, cfg, sink, map_budget_, pool_);
		next->worker = std::jthread([runtime = next.get()](std::stop_token stop) { runtime->run(stop); });
		std::lock_guard lock(mutex_);
		runtime_ = std::move(next);
		return Status::Ok();
	} catch (const std::exception& e) {
		std::lock_guard lock(mutex_);
		inactive_ = capabilities_for(e.what());
		return Status::Unavailable(e.what());
	}
}

Status Source::reconfigure(const causality::ProbePolicy& policy) {
	std::shared_ptr<Runtime> runtime;
	{
		std::lock_guard lock(mutex_);
		runtime = runtime_;
	}
	if (!runtime)
		return Status::Unavailable("linux source not started");
	return runtime->configure(policy);
}

void Source::stop() noexcept {
	std::lock_guard lifecycle(lifecycle_);
	std::shared_ptr<Runtime> runtime;
	{
		std::lock_guard lock(mutex_);
		runtime = std::move(runtime_);
	}
	if (!runtime)
		return;
	{
		std::lock_guard lock(runtime->mu);
		runtime->closing = true;
		runtime->probes.detach();
	}
	runtime->worker.request_stop();
	runtime->worker.join();
}

}  // namespace etrace::agent::linux_source
