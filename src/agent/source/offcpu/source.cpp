#include "agent/source/offcpu/source.h"
#include "agent/source/offcpu/bpf/rate_limit.h"

#include <bpf/libbpf.h>
#include <time.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <filesystem>
#include <format>
#include <fstream>
#include <limits>
#include <sstream>
#include <thread>
#include <tuple>
#include <type_traits>

#include "agent/source/offcpu/gpu.h"
#include "platform/sync.h"

namespace etrace::agent::offcpu::objects {
extern const std::string_view offcpu_fp;
extern const std::string_view offcpu_dwarf;
extern const std::string_view offcpu_fp_ts;
extern const std::string_view offcpu_dwarf_ts;
}  // namespace etrace::agent::offcpu::objects

namespace etrace::agent::offcpu {

namespace {

constexpr const char* kDropReasons[] = {"stack", "counts", "start", "wake", "event", "chain", "gpu", "gpu_identity"};
constexpr uint32_t kEventDropIndex = 4;
constexpr uint32_t kGpuGapIndex = 7;

// Record kinds written by the dump_waits iterator, see offcpu.bpf.c.
constexpr uint32_t kDumpStart = 1;
constexpr uint32_t kDumpGpu = 2;
struct DumpHeader {
	uint32_t tid;
	uint32_t kind;
};

// kMinUnwindRefresh bounds how often one process's mappings are re-read
// when the walker keeps meeting unknown addresses, e.g. in JIT code.
constexpr auto kMinUnwindRefresh = std::chrono::seconds(10);

uint64_t mono_now() {
	timespec ts{};
	clock_gettime(CLOCK_MONOTONIC, &ts);
	return static_cast<uint64_t>(ts.tv_sec) * 1000000000ULL + static_cast<uint64_t>(ts.tv_nsec);
}

int64_t mono_to_wall() {
	int64_t before = unix_nano(now());
	auto mono = static_cast<int64_t>(mono_now());
	int64_t after = unix_nano(now());
	return (before + after) / 2 - mono;
}

uint64_t ns(Duration d) {
	return static_cast<uint64_t>(d.count());
}

size_t possible_cpus() {
	static const size_t cpus = static_cast<size_t>(std::max(libbpf_num_possible_cpus(), 1));
	return cpus;
}

std::optional<uint64_t> percpu_u64(int fd, uint32_t index) {
	std::vector<uint64_t> per_cpu(possible_cpus());
	if (bpf_map_lookup_elem(fd, &index, per_cpu.data()) != 0) {
		return std::nullopt;
	}
	uint64_t sum = 0;
	for (auto v : per_cpu) {
		sum += v;
	}
	return sum;
}

uint64_t size_maps(BpfObject& object, const Options& options, bool dwarf) {
	if (dwarf) {
		object.set_max_entries("unwind_rows", static_cast<uint32_t>(options.unwind.max_rows));
		object.set_max_entries("unwind_procs", static_cast<uint32_t>(options.unwind.max_processes));
	}
	return options.map_budget ? object.fit_maps(options.map_budget) : 0;
}

}  // namespace

void validate_map_budget(const Options& options) {
	if (!options.map_budget || options.state_store != kStateHash)
		throw Error("offcpu requires a nonzero map budget and bounded hash storage");
	// Auto can fall back to frame pointers. Each candidate is sized again before kernel load.
	const bool dwarf = options.user_stacks && options.unwind.mode == kUnwindDwarf;
	BpfObject object(dwarf ? objects::offcpu_dwarf : objects::offcpu_fp, "offcpu");
	size_maps(object, options, dwarf);
}

Source::Source(Options o, Deps deps)
    : opts_(std::move(o)),
      proc_root_(deps.proc_root),
      log_(deps.log.with({{"source", "offcpu"}})),
      drops_(deps.registry.gauge_family("etrace_offcpu_bpf_drops")),
      traffic_(deps.registry.gauge_family("etrace_offcpu_bpf_traffic")),
      entries_(deps.registry.counter("etrace_offcpu_aggregated_entries_total")),
      events_(deps.registry.counter("etrace_offcpu_events_total")),
      events_dropped_(deps.registry.counter("etrace_offcpu_events_dropped_total")),
      unwinder_mode_(deps.registry.gauge_family("etrace_offcpu_user_unwinder",
                                                "Set to 1 for the user stack unwinder in use.")),
      gpu_libraries_(deps.registry.gauge("etrace_offcpu_gpu_libraries",
                                         "CUDA and NCCL libraries with GPU wait probes attached.")),
      gpu_unsupported_(deps.registry.gauge("etrace_offcpu_gpu_unsupported",
                                           "Set to 1 when GPU waits are enabled but the kernel cannot run them.")),
      gpu_launch_tracking_(deps.registry.gauge("etrace_offcpu_gpu_launch_tracking",
                                               "Set to 1 while kernel launches are probed to name GPU waits.")),
      unwind_metrics_(deps.registry),
      state_store_(deps.registry.gauge_family("etrace_offcpu_state_store",
                                              "Set to 1 for the per-thread state store in use.")),
      event_limit_(deps.registry.gauge("etrace_offcpu_event_limit",
                                       "Maximum buffered off-CPU events per collection interval.")),
      event_sample_(deps.registry.gauge("etrace_offcpu_event_sample_percent",
                                        "Percentage of untraced off-CPU events retained.")),
      unwind_depth_gauge_(
              deps.registry.gauge("etrace_offcpu_unwind_depth", "Maximum user and kernel stack frames emitted.")) {
	max_events_.store(static_cast<uint32_t>(opts_.max_events_per_interval));
	sample_percent_.store(static_cast<uint32_t>(opts_.sample_percent));
	event_limit_.Set(static_cast<double>(max_events_.load()));
	event_sample_.Set(static_cast<double>(sample_percent_.load()));
	unwind_depth_gauge_.Set(static_cast<double>(unwind_depth_.load()));
}

Source::~Source() {
	close();
}

void Source::configure(BpfObject& obj) {
	obj.set_const<uint32_t>("target_tgid", opts_.target_pid);
	if (opts_.target_birth_ns) {
		const long hz = ::sysconf(_SC_CLK_TCK);
		if (hz <= 0 || 1000000000 % hz)
			throw Error("unsupported process birth clock");
		obj.set_const<uint64_t>("target_birth_ns", opts_.target_birth_ns);
		obj.set_const<uint64_t>("target_tick_ns", 1000000000 / hz);
	}
	obj.set_const<uint32_t>("stack_rate", opts_.stack_rate);
	obj.set_const<uint32_t>("trace_rate", opts_.trace_rate);
	obj.set_const<uint64_t>("min_block_ns", ns(opts_.min_block));
	obj.set_const<uint64_t>("max_block_ns", opts_.max_block > Duration(0) ? ns(opts_.max_block)
	                                                                      : std::numeric_limits<uint64_t>::max());
	obj.set_const<uint8_t>("include_preempted", opts_.include_preempted ? 1 : 0);
	obj.set_const<uint8_t>("capture_user_stacks", opts_.user_stacks ? 1 : 0);
	obj.set_const<uint8_t>("emit_traced_events", opts_.trace_context.enabled ? 1 : 0);
	obj.set_const<uint64_t>("slow_event_ns", ns(opts_.slow_event));
	obj.set_const<uint32_t>("chain_depth", static_cast<uint32_t>(opts_.chain_depth));
	obj.set_const<uint64_t>("gpu_min_wait_ns", ns(opts_.gpu.min_wait));
	obj.set_const<uint8_t>("cheap_target_filter", opts_.cheap_target_filter ? 1 : 0);
	obj.set_const<uint8_t>("details_enabled", opts_.details_enabled ? 1 : 0);
	obj.set_const<uint8_t>("key_facts_required", opts_.key_facts_required ? 1 : 0);
	obj.set_const<uint8_t>("gpu_enabled", gpu_ ? 1 : 0);
	obj.set_const<uint8_t>("tls_enabled", opts_.trace_context.enabled ? 1 : 0);
	for (const auto* p : {gpu::kEnterProg, gpu::kExitProg, gpu::kNcclProg, gpu::kCreateProg, gpu::kCreateRetProg,
	                      gpu::kDestroyProg, gpu::kEventRecordProg, gpu::kStreamWaitProg, gpu::kContextProg,
	                      gpu::kContextRetProg, gpu::kMarkerRetProg}) {
		obj.set_autoload(p, gpu_);
	}
	for (const auto* p : {gpu::kLaunchProg, gpu::kLaunchRetProg, gpu::kFnEnterProg, gpu::kFnExitProg}) {
		obj.set_autoload(p, gpu_ && opts_.gpu.launches);
	}
}

std::unique_ptr<BpfObject> Source::load_object(bool dwarf, bool task_storage) {
	std::string_view elf = dwarf ? (task_storage ? objects::offcpu_dwarf_ts : objects::offcpu_dwarf)
	                             : (task_storage ? objects::offcpu_fp_ts : objects::offcpu_fp);
	auto obj = std::make_unique<BpfObject>(
	        elf, std::format("offcpu{}{}", dwarf ? "_dwarf" : "", task_storage ? "_ts" : ""));
	configure(*obj);
	map_bytes_ = size_maps(*obj, opts_, dwarf);
	obj->load();
	return obj;
}

// state_stores lists the per-thread state stores to try, preferred first.
std::vector<bool> Source::state_stores() const {
	if (opts_.state_store == kStateHash) {
		return {false};
	}
	bool supported = task_storage_supported();
	if (opts_.state_store == kStateTaskStorage) {
		if (!supported) {
			throw Error(
			        "state_store task_storage needs task storage that the kernel allocates in any context "
			        "(Linux 6.4)");
		}
		return {true};
	}
	return supported ? std::vector<bool>{true, false} : std::vector<bool>{false};
}

// load picks the BPF object for the configured unwinder and state store. In
// auto mode a kernel that rejects the DWARF walker (older than 5.17, or a
// verifier limit) gets the frame pointer object, and a rejected task storage
// object falls back to the hash map one; both choices are logged and
// exported as etrace_offcpu_user_unwinder and etrace_offcpu_state_store.
Source::Loaded Source::load() {
	auto stores = state_stores();
	auto with_store = [&](bool dwarf) {
		for (size_t i = 0;; ++i) {
			try {
				return Loaded{load_object(dwarf, stores[i]), dwarf ? kUnwindDwarf : kUnwindFramePointer,
				              stores[i]};
			} catch (const Error& e) {
				if (i + 1 == stores.size()) {
					throw;
				}
				log_.warn("task storage state unavailable, falling back to hash maps",
				          {{"err", e}, {"dwarf", dwarf}});
			}
		}
	};
	if (!opts_.user_stacks || opts_.unwind.mode == kUnwindFramePointer) {
		return with_store(false);
	}
	try {
		return with_store(true);
	} catch (const Error& e) {
		if (opts_.unwind.mode == kUnwindDwarf) {
			throw;
		}
		log_.warn("dwarf user stack unwinder unavailable, falling back to frame pointers", {{"err", e}});
	}
	return with_store(false);
}

BpfObject::RuntimeStats Source::runtime_stats() {
	std::lock_guard lock(mu_);
	return obj_ ? obj_->runtime_stats() : BpfObject::RuntimeStats{};
}

void Source::start() {
	std::lock_guard lock(mu_);
	raise_memlock();
	gpu_ = opts_.gpu.enabled && attach_cookies_supported();
	if (opts_.gpu.enabled && !gpu_) {
		log_.warn("GPU waits disabled: the kernel does not pass attach cookies to uprobes (needs Linux 5.15)");
		gpu_unsupported_.Set(1);
	}
	auto loaded = load();
	obj_ = std::move(loaded.obj);
	const auto& mode = loaded.unwind_mode;
	dwarf_loaded_ = mode == kUnwindDwarf;
	task_storage_ = loaded.task_storage;
	active_unwind_mode_.store(dwarf_loaded_ ? 1 : 2);
	unwinder_mode_.Add({{"mode", mode}}).Set(1);
	state_store_.Add({{"store", task_storage_ ? kStateTaskStorage : kStateHash}}).Set(1);
	uint32_t zero = 0;
	uint32_t sample = sample_percent_.load();
	if (bpf_map_update_elem(obj_->map_fd("sample_percent"), &zero, &sample, BPF_ANY) != 0) {
		auto err = std::format("set initial sample percent: {}", std::strerror(errno));
		close_locked();
		throw Error(err);
	}
	try {
		std::vector<std::string> progs{"on_switch", "on_waking", "on_exit"};
		if (mode == kUnwindDwarf) {
			progs.emplace_back("on_exec");
		}
		for (const auto& p : progs) {
			links_.push_back(obj_->attach(p));
		}
		rb_ = ring_buffer__new(obj_->map_fd("events"), &Source::on_event, this, nullptr);
		if (!rb_) {
			throw Error(std::format("open ring buffer: {}", std::strerror(errno)));
		}
		reader_ = std::jthread([this](std::stop_token st) { read_events(st); });
		if (mode == kUnwindDwarf) {
			start_unwinder();
		}
		if (opts_.user_stacks && opts_.unwind.python_stacks) {
			start_python_unwinder();
		}
		if (opts_.trace_context.enabled) {
			probes_ = std::make_unique<uprobes::Manager>(
			        uprobes::Scanner{proc_root_, opts_.trace_context.library_patterns,
			                         opts_.trace_context.paths},
			        uprobes::single(opts_.trace_context.symbol, "on_tls_register"), "trace context", *obj_,
			        log_);
			probe_thread_ = std::jthread(
			        [this](std::stop_token st) { probes_->run(st, opts_.trace_context.scan_interval); });
		}
		if (gpu_) {
			start_gpu();
		}
		if (opts_.policy.enabled) {
			policy::Decision initial{std::clamp(max_events_.load(), opts_.policy.min_events_per_interval,
			                                    opts_.policy.max_events_per_interval),
			                         std::clamp(unwind_depth_.load(), opts_.policy.min_unwind_depth,
			                                    opts_.policy.max_unwind_depth),
			                         std::clamp(sample_percent_.load(), opts_.policy.min_sample_percent,
			                                    opts_.policy.max_sample_percent),
			                         mode};
			policy_ = std::make_unique<policy::Controller>(
			        opts_.policy, std::move(initial), [this] { return policy_signals(); },
			        [this](const policy::Decision& d) { return apply_policy(d); }, log_);
			policy_thread_ = std::jthread([this](std::stop_token st) { policy_->run(st); });
		}
	} catch (...) {
		close_locked();
		throw;
	}
}

void Source::start_gpu() {
	last_gpu_gaps_ = 0;
	uprobes::Scanner sc{proc_root_, opts_.gpu.library_patterns, opts_.gpu.paths, opts_.target_pid};
	gpu_probes_ = std::make_unique<uprobes::Manager>(sc, gpu::probes, "gpu", *obj_, log_);
	if (opts_.gpu.launches) {
		launch_probes_ =
		        std::make_unique<uprobes::Manager>(sc, gpu::launch_probes, "gpu launches", *obj_, log_);
		gpu_launch_tracking_.Set(1);
	}
	last_launch_check_ = std::chrono::steady_clock::now();
	gpu_thread_ = std::jthread([this](std::stop_token st) {
		do {
			sync_gpu();
		} while (sleep_for(st, opts_.gpu.scan_interval));
	});
}

// sync_gpu attaches GPU probes to new libraries. Launch probes are detached
// for good when launches since the last check exceeded max_launch_rate: each
// hit costs a uprobe trap on the thread that launches.
void Source::sync_gpu() {
	gpu_probes_->sync();
	gpu_libraries_.Set(static_cast<double>(gpu_probes_->attached()));
	std::lock_guard lock(gpu_mu_);
	if (!launch_probes_) {
		return;
	}
	auto now = std::chrono::steady_clock::now();
	auto hits = launch_hits();
	double secs = std::chrono::duration<double>(now - last_launch_check_).count();
	double rate = secs > 0 ? static_cast<double>(hits - last_launch_hits_) / secs : 0;
	last_launch_hits_ = hits;
	last_launch_check_ = now;
	if (rate > opts_.gpu.max_launch_rate) {
		log_.warn(
		        "GPU launch tracking stopped: launch rate above gpu.max_launch_rate; waits keep no kernel "
		        "names",
		        {{"rate", rate}, {"max", opts_.gpu.max_launch_rate}});
		launch_probes_->close();
		launch_probes_.reset();
		gpu_launch_tracking_.Set(0);
		return;
	}
	launch_probes_->sync();
}

uint64_t Source::launch_hits() {
	std::vector<uint64_t> per_cpu(static_cast<size_t>(std::max(libbpf_num_possible_cpus(), 1)));
	uint32_t zero = 0;
	if (bpf_map_lookup_elem(obj_->map_fd("launch_hits"), &zero, per_cpu.data()) != 0) {
		return last_launch_hits_;
	}
	uint64_t sum = 0;
	for (auto v : per_cpu) {
		sum += v;
	}
	return sum;
}

void Source::start_unwinder() {
	unwind_store_ = std::make_unique<unwinder::BpfStore>(obj_->map_fd("unwind_rows"), obj_->map_fd("unwind_procs"),
	                                                     obj_->map_fd("unwind_miss"));
	unwinder::Config cfg;
	cfg.proc_root = proc_root_;
	cfg.capacity = static_cast<uint32_t>(opts_.unwind.max_rows);
	cfg.min_refresh = kMinUnwindRefresh;
	cfg.loads_per_sync = 64;
	cfg.max_tables = 4096;
	unwind_ = std::make_unique<unwinder::Manager>(cfg, *unwind_store_, log_, unwind_metrics_);
	unwind_thread_ = std::jthread([this](std::stop_token st) {
		if (opts_.target_pid != 0) {
			unwind_->load(opts_.target_pid);
		}
		do {
			try {
				unwind_->sync();
			} catch (const std::exception& e) {
				log_.warn("unwind table sync failed", {{"err", e}});
			}
		} while (sleep_for(st, opts_.unwind.refresh_interval));
	});
}

void Source::start_python_unwinder() {
	py_unwind_ = std::make_unique<PythonUnwinder>(proc_root_, opts_.target_pid, obj_->map_fd("py_tstates"),
	                                              obj_->map_fd("py_stacks"), obj_->map_fd("py_procs"), log_);
	try {
		py_unwind_->sync();
	} catch (const std::exception& e) {
		log_.warn("initial python unwind sync failed", {{"err", e}});
	}
	py_unwind_thread_ = std::jthread([this](std::stop_token st) {
		while (sleep_for(st, opts_.unwind.refresh_interval)) {
			try {
				py_unwind_->sync();
			} catch (const std::exception& e) {
				log_.warn("python unwind sync failed", {{"err", e}});
			}
		}
	});
}

int Source::on_event(void* ctx, void* data, size_t size) {
	auto* s = static_cast<Source*>(ctx);
	auto ev = decode_event(std::span(static_cast<const char*>(data), size));
	if (!ev) {
		s->events_dropped_.Increment();
		s->policy_decode_drops_.fetch_add(1);
		return 0;
	}
	s->batch_.push_back(*ev);
	return 0;
}

// read_events drains the ring buffer in batches: records are copied into a
// thread-owned buffer during a poll and moved to the pending list under one
// lock acquisition per poll.
void Source::read_events(std::stop_token st) {
	batch_.reserve(1024);
	while (!st.stop_requested()) {
		int n = ring_buffer__poll(rb_, 100);
		if (n < 0 && n != -EINTR) {
			log_.warn("ring buffer read failed", {{"err", std::strerror(-n)}});
			return;
		}
		if (batch_.empty()) {
			continue;
		}
		size_t accepted = 0, dropped = 0;
		auto limit = max_events_.load();
		{
			std::lock_guard lock(ev_mu_);
			auto room = static_cast<size_t>(limit) - std::min(pending_.size(), static_cast<size_t>(limit));
			accepted = std::min(room, batch_.size());
			pending_.insert(pending_.end(), batch_.begin(),
			                batch_.begin() + static_cast<std::ptrdiff_t>(accepted));
			dropped = batch_.size() - accepted;
		}
		batch_.clear();
		if (accepted) {
			events_.Increment(static_cast<double>(accepted));
			policy_accepted_events_.fetch_add(accepted);
		}
		if (dropped) {
			events_dropped_.Increment(static_cast<double>(dropped));
			policy_capacity_drops_.fetch_add(dropped);
		}
	}
}

StackLookup Source::stack_lookup(std::unordered_map<uint64_t, std::vector<uint64_t>>& cache) const {
	int fd = obj_->map_fd("stacks");
	return [fd, &cache, this](uint64_t id) -> const std::vector<uint64_t>& {
		auto [it, inserted] = cache.try_emplace(id);
		if (inserted) {
			RawStack st{};
			if (bpf_map_lookup_elem(fd, &id, &st) == 0) {
				it->second = stack_ips(st);
				auto depth = unwind_depth_.load();
				if (it->second.size() > depth) {
					it->second.resize(depth);
				}
			}
		}
		return it->second;
	};
}

KernelLookup Source::kernel_lookup() {
	int fd = obj_->map_fd("kernel_names");
	using Key = std::tuple<uint32_t, uint64_t, uint8_t>;
	return [this, fd, cache = std::map<Key, std::string>{}](uint32_t tgid, uint64_t handle,
	                                                        uint8_t kind) mutable -> std::string {
		auto [it, inserted] = cache.try_emplace(Key{tgid, handle, kind});
		if (inserted && kind == gpu::kKernelCaller) {
			if (!launch_resolver_) {
				launch_resolver_ =
				        std::make_unique<symbol::ProcResolver>(symbol::Config{.proc_root = proc_root_});
			}
			it->second = gpu::caller_kernel(launch_resolver_->user(tgid, handle).function);
			return it->second;
		}
		if (inserted) {
			RawHandleKey key{tgid, 0, handle};
			RawKernelName n{};
			if (bpf_map_lookup_elem(fd, &key, &n) == 0) {
				it->second = cstr(n.name, sizeof n.name);
			}
		}
		return it->second;
	};
}

PythonLookup Source::python_lookup() {
	if (!py_unwind_) {
		return {};
	}
	return [this](uint32_t tgid, uint64_t py_stack_id) -> std::vector<model::Frame> {
		return py_unwind_->resolve_stack(tgid, py_stack_id);
	};
}

void Source::collect(model::Batch& b) {
	std::lock_guard lock(mu_);
	if (!obj_) {
		throw Error("source not started");
	}
	uint32_t idle = gen_ & 1;
	uint32_t generation = ++gen_;
	uint32_t zero = 0;
	if (bpf_map_update_elem(obj_->map_fd("generation"), &zero, &generation, BPF_ANY) != 0) {
		throw Error("set collection generation");
	}
	std::this_thread::sleep_for(opts_.drain_grace);

	std::unordered_map<uint64_t, std::vector<uint64_t>> stacks;
	auto lookup = stack_lookup(stacks);
	KernelLookup kernels;
	if (gpu_ && opts_.gpu.launches) {
		kernels = kernel_lookup();
	}
	PythonLookup python = python_lookup();
	int chains_fd = obj_->map_fd("chains");
	std::unordered_map<uint64_t, std::optional<RawChain>> chains;
	auto chain_of = [&](uint64_t id) -> const RawChain* {
		if (id == 0) {
			return nullptr;
		}
		auto [it, inserted] = chains.try_emplace(id);
		if (inserted) {
			RawChain c{};
			if (bpf_map_lookup_elem(chains_fd, &id, &c) == 0) {
				it->second = c;
			}
		}
		return it->second ? &*it->second : nullptr;
	};

	int counts = obj_->map_fd(std::format("counts_{}", idle));
	static_assert(sizeof(RawVal) % 8 == 0, "BPF per-CPU map values are 8-byte aligned");
	std::vector<RawVal> per_cpu(possible_cpus());
	std::vector<RawKey> keys;
	RawKey key{}, next{};
	const void* prev = nullptr;
	while (bpf_map_get_next_key(counts, prev, &next) == 0) {
		key = next;
		prev = &key;
		if (bpf_map_lookup_elem(counts, &key, per_cpu.data()) != 0) {
			continue;
		}
		RawVal val{};
		for (const auto& cpu_val : per_cpu) {
			val.total_ns += cpu_val.total_ns;
			val.count += cpu_val.count;
			for (int i = 0; i < kMaxHops; ++i) {
				val.hop_wait_ns[i] += cpu_val.hop_wait_ns[i];
			}
		}
		if (val.count > 0) {
			b.offcpu.push_back(to_sample(key, val, chain_of(key.chain_id), lookup, kernels, python));
		}
		keys.push_back(key);
	}
	if (errno != ENOENT) {
		throw Error(std::format("iterate counts: {}", std::strerror(errno)));
	}
	for (const auto& k : keys) {
		bpf_map_delete_elem(counts, &k);
	}
	entries_.Increment(static_cast<double>(keys.size()));

	std::vector<RawEvent> pending;
	{
		std::lock_guard ev_lock(ev_mu_);
		pending.swap(pending_);
	}
	auto offset = mono_to_wall();
	b.events.reserve(b.events.size() + pending.size());
	for (const auto& e : pending) {
		b.events.push_back(to_event(e, offset, lookup, kernels, python));
	}
	report_drops(b);
}

std::vector<model::OffCPUEvent> Source::blocked() {
	std::lock_guard lock(mu_);
	if (!obj_) {
		throw Error("source not started");
	}
	auto now = mono_now();
	auto offset = mono_to_wall();
	std::unordered_map<uint64_t, std::vector<uint64_t>> stacks;
	auto lookup = stack_lookup(stacks);
	std::vector<std::pair<uint32_t, RawStart>> starts;
	std::vector<std::pair<uint32_t, RawGpuWait>> waits;
	open_waits(starts, waits);
	PythonLookup python = python_lookup();
	std::vector<model::OffCPUEvent> out;
	std::set<uint32_t> in_gpu;
	if (gpu_) {
		gpu_blocked(now, offset, lookup, waits, out, in_gpu);
	}
	for (const auto& [tid, st] : starts) {
		if (st.ts > now || now - st.ts < ns(opts_.min_block) || (st.in_gpu && in_gpu.contains(tid))) {
			continue;
		}
		auto comm = task_comm(st.tgid, tid);
		if (!comm) {
			continue;
		}
		auto ev = to_blocked(st, tid, *comm, now, offset, lookup, python);
		if (st.py_stack == 0 && py_unwind_) {
			auto live = py_unwind_->unwind_live(st.tgid, tid);
			ev.stack.insert(ev.stack.end(), std::make_move_iterator(live.begin()),
			                std::make_move_iterator(live.end()));
		}
		out.push_back(std::move(ev));
	}
	return out;
}

void Source::open_waits(std::vector<std::pair<uint32_t, RawStart>>& starts,
                        std::vector<std::pair<uint32_t, RawGpuWait>>& gpu) const {
	if (task_storage_) {
		auto raw = obj_->read_iter("dump_waits");
		size_t at = 0;
		while (raw.size() - at >= sizeof(DumpHeader)) {
			DumpHeader hdr{};
			std::memcpy(&hdr, raw.data() + at, sizeof hdr);
			at += sizeof hdr;
			size_t need = hdr.kind == kDumpStart ? sizeof(RawStart)
			              : hdr.kind == kDumpGpu ? sizeof(RawGpuWait)
			                                     : 0;
			if (need == 0 || raw.size() - at < need) {
				throw Error(std::format("malformed wait dump record kind {} at {}", hdr.kind, at));
			}
			if (hdr.kind == kDumpStart) {
				RawStart st{};
				std::memcpy(&st, raw.data() + at, sizeof st);
				starts.emplace_back(hdr.tid, st);
			} else {
				RawGpuWait w{};
				std::memcpy(&w, raw.data() + at, sizeof w);
				gpu.emplace_back(hdr.tid, w);
			}
			at += need;
		}
		if (at != raw.size()) {
			throw Error("truncated wait dump");
		}
		return;
	}
	auto walk = [](int fd, auto& out, const char* what) {
		uint32_t tid = 0, next = 0;
		const void* prev = nullptr;
		while (bpf_map_get_next_key(fd, prev, &next) == 0) {
			tid = next;
			prev = &tid;
			typename std::decay_t<decltype(out)>::value_type::second_type value{};
			if (bpf_map_lookup_elem(fd, &tid, &value) == 0) {
				out.emplace_back(tid, value);
			}
		}
		if (errno != ENOENT) {
			throw Error(std::format("iterate {}: {}", what, std::strerror(errno)));
		}
	};
	walk(obj_->map_fd("starts"), starts, "blocked threads");
	if (gpu_) {
		walk(obj_->map_fd("gpu_waits"), gpu, "GPU waits");
	}
}

std::optional<std::string> Source::task_comm(uint32_t tgid, uint32_t tid) const {
	std::ifstream in(std::format("{}/{}/task/{}/comm", proc_root_, tgid, tid));
	if (!in) {
		return std::nullopt;
	}
	std::string comm;
	std::getline(in, comm);
	while (!comm.empty() && std::isspace(static_cast<unsigned char>(comm.back()))) {
		comm.pop_back();
	}
	return comm;
}

void Source::gpu_blocked(uint64_t now, int64_t offset, const StackLookup& lookup,
                         const std::vector<std::pair<uint32_t, RawGpuWait>>& waits,
                         std::vector<model::OffCPUEvent>& out, std::set<uint32_t>& tids) {
	KernelLookup kernels;
	if (opts_.gpu.launches) {
		kernels = kernel_lookup();
	}
	PythonLookup python = python_lookup();
	for (const auto& [tid, w] : waits) {
		if (w.depth == 0) {
			continue;
		}
		tids.insert(tid);
		if (w.ts > now || now - w.ts < ns(opts_.gpu.min_wait)) {
			continue;
		}
		auto comm = task_comm(w.tgid, tid);
		if (!comm) {
			continue;
		}
		auto ev = to_gpu_blocked(w, tid, *comm, now, offset, lookup, kernels, python);
		if (w.py_stack == 0 && py_unwind_) {
			auto live = py_unwind_->unwind_live(w.tgid, tid);
			ev.stack.insert(ev.stack.end(), std::make_move_iterator(live.begin()),
			                std::make_move_iterator(live.end()));
		}
		out.push_back(std::move(ev));
	}
}

size_t Source::probes_attached() {
	return probes_ ? probes_->attached() : 0;
}

void Source::sync_probes() {
	if (probes_) {
		probes_->sync();
	}
}

size_t Source::gpu_libraries_probed() {
	return gpu_probes_ ? gpu_probes_->attached() : 0;
}

std::string Source::unwind_mode() const {
	return active_unwind_mode_.load() == 1 ? kUnwindDwarf : kUnwindFramePointer;
}

std::string Source::state_store() const {
	return task_storage_ ? kStateTaskStorage : kStateHash;
}

size_t Source::gpu_launch_libraries_probed() {
	std::lock_guard lock(gpu_mu_);
	return launch_probes_ ? launch_probes_->attached() : 0;
}

void Source::sync_gpu_probes() {
	if (gpu_probes_) {
		sync_gpu();
	}
}

bool Source::unwind_loaded(uint32_t tgid) {
	std::lock_guard lock(mu_);
	if (!obj_) {
		return false;
	}
	unwinder::Proc p;
	return bpf_map_lookup_elem(obj_->map_fd("unwind_procs"), &tgid, &p) == 0;
}

void Source::report_drops(model::Batch& batch) {
	constexpr const char* stages[] = {"entered",        "attempted",         "lost",
	                                  "trace_present",  "trace_throttled",   "stack_throttled",
	                                  "stack_captured", "duration_filtered", "submitted"};
	static_assert(std::size(stages) == TRAFFIC_COUNT);
	const int traffic = obj_->map_fd("traffic");
	for (uint32_t i = 0; i < std::size(stages); ++i)
		if (auto count = percpu_u64(traffic, i))
			traffic_.Add({{"stage", stages[i]}}).Set(static_cast<double>(*count));
	int fd = obj_->map_fd("drops");
	for (uint32_t i = 0; i < std::size(kDropReasons); i++) {
		if (auto v = percpu_u64(fd, i)) {
			drops_.Add({{"reason", kDropReasons[i]}}).Set(static_cast<double>(*v));
			if (i == kGpuGapIndex) {
				batch.gpu_identity_gaps += *v >= last_gpu_gaps_ ? *v - last_gpu_gaps_ : *v;
				last_gpu_gaps_ = *v;
			}
		} else if (gpu_ && i == kGpuGapIndex) {
			++batch.gpu_identity_gaps;
		}
	}
}

uint64_t Source::bpf_drop_count() const {
	if (!obj_) {
		return 0;
	}
	auto fd = obj_->map_fd("drops");
	uint64_t total = 0;
	for (uint32_t i = 0; i < std::size(kDropReasons); i++) {
		// Failed GPU map writes already contribute to the GPU pressure counter.
		if (i == kEventDropIndex || i == kGpuGapIndex) {
			continue;
		}
		if (auto value = percpu_u64(fd, i)) {
			total += *value;
		}
	}
	return total;
}

uint32_t Source::process_count() const {
	std::error_code ec;
	if (opts_.target_pid != 0) {
		auto path = std::filesystem::path(proc_root_) / std::to_string(opts_.target_pid);
		return std::filesystem::exists(path, ec) ? 1 : 0;
	}
	uint32_t count = 0;
	for (const auto& entry : std::filesystem::directory_iterator(proc_root_, ec)) {
		auto name = entry.path().filename().string();
		if (!name.empty() && name.find_first_not_of("0123456789") == std::string::npos && name != "0") {
			count++;
		}
	}
	return ec ? 0 : count;
}

policy::Signals Source::policy_signals() {
	policy::Signals signals;
	signals.cpu_seconds = policy::process_cpu_seconds();
	signals.accepted_events = policy_accepted_events_.load();
	signals.capacity_drops = policy_capacity_drops_.load();
	signals.decode_drops = policy_decode_drops_.load();
	signals.rejected_events = signals.capacity_drops + signals.decode_drops;
	signals.bpf_drops = bpf_drop_count();
	signals.processes = process_count();
	auto mode = active_unwind_mode_.load();
	signals.unwind_mode = mode == 1 ? kUnwindDwarf : kUnwindFramePointer;
	signals.dwarf_available = dwarf_loaded_;

	if (obj_) {
		auto counter = [](int fd, uint32_t index) { return percpu_u64(fd, index).value_or(0); };
		int traffic = obj_->map_fd("traffic");
		int sampled = obj_->map_fd("sample_drops");
		signals.raw_waits = counter(traffic, WAIT_ENTERED);
		signals.ringbuf_drops = counter(traffic, EVENT_LOST);
		signals.sampled_waits = counter(sampled, 0);
		auto runtime = obj_->runtime_stats();
		signals.bpf_run_time_ns = runtime.run_time_ns;
		signals.bpf_run_cnt = runtime.run_cnt;
	}

	auto limit = max_events_.load();
	size_t pending = 0;
	{
		std::lock_guard lock(ev_mu_);
		pending = pending_.size();
	}
	signals.queue_saturation = delivery_pressure_.load() ? 1
	                           : limit == 0              ? 0
	                                                     : static_cast<double>(pending) / limit;
	return signals;
}

policy::ApplyResult Source::apply_policy(const policy::Decision& decision) {
	policy::ApplyResult result{true, decision};
	result.actual.max_events_per_interval = std::max(1u, decision.max_events_per_interval);
	result.actual.sample_percent = std::min(100u, decision.sample_percent);
	result.actual.unwind_depth =
	        std::clamp(decision.unwind_depth, 1u, static_cast<uint32_t>(policy::kMaxUnwindDepth));

	auto old_sample = sample_percent_.load();
	uint32_t zero = 0;
	if (obj_ &&
	    bpf_map_update_elem(obj_->map_fd("sample_percent"), &zero, &result.actual.sample_percent, BPF_ANY) != 0) {
		result.actual.sample_percent = old_sample;
		result.success = false;
		log_.warn("apply sample policy failed", {{"err", std::strerror(errno)}});
	} else {
		sample_percent_.store(result.actual.sample_percent);
	}

	max_events_.store(result.actual.max_events_per_interval);
	unwind_depth_.store(result.actual.unwind_depth);
	event_limit_.Set(static_cast<double>(result.actual.max_events_per_interval));
	event_sample_.Set(static_cast<double>(result.actual.sample_percent));
	unwind_depth_gauge_.Set(static_cast<double>(result.actual.unwind_depth));

	auto active = active_unwind_mode_.load();
	std::string active_mode = active == 1 ? kUnwindDwarf : kUnwindFramePointer;
	if (decision.unwind_mode.empty()) {
		result.actual.unwind_mode = active_mode;
		return result;
	}
	if (!dwarf_loaded_) {
		result.actual.unwind_mode = active_mode;
		if (decision.unwind_mode != active_mode) {
			result.success = false;
		}
		return result;
	}
	int desired = decision.unwind_mode == kUnwindFramePointer ? 1 : 0;
	struct {
		uint32_t depth;
		uint32_t mode;
	} config{result.actual.unwind_depth, static_cast<uint32_t>(desired)};
	if (bpf_map_update_elem(obj_->map_fd("unwind_config"), &zero, &config, BPF_ANY) != 0) {
		result.actual.unwind_depth = unwind_depth_.load();
		result.actual.unwind_mode = active_mode;
		result.success = false;
		log_.warn("apply unwind policy failed", {{"err", std::strerror(errno)}});
		return result;
	}
	auto previous = active_unwind_mode_.exchange(desired == 0 ? 1 : 2);
	if (previous != 0 && previous != (desired == 0 ? 1 : 2)) {
		unwinder_mode_.Add({{"mode", previous == 1 ? kUnwindDwarf : kUnwindFramePointer}}).Set(0);
		unwinder_mode_.Add({{"mode", desired == 0 ? kUnwindDwarf : kUnwindFramePointer}}).Set(1);
	}
	result.actual.unwind_mode = desired == 0 ? kUnwindDwarf : kUnwindFramePointer;
	return result;
}

void Source::close() {
	std::lock_guard lock(mu_);
	close_locked();
}

void Source::close_locked() {
	if (policy_thread_.joinable()) {
		policy_thread_.request_stop();
		policy_thread_.join();
	}
	policy_.reset();
	if (py_unwind_thread_.joinable()) {
		py_unwind_thread_.request_stop();
		py_unwind_thread_.join();
	}
	py_unwind_.reset();
	if (unwind_thread_.joinable()) {
		unwind_thread_.request_stop();
		unwind_thread_.join();
	}
	if (probe_thread_.joinable()) {
		probe_thread_.request_stop();
		probe_thread_.join();
	}
	if (probes_) {
		probes_->close();
		probes_.reset();
	}
	if (gpu_thread_.joinable()) {
		gpu_thread_.request_stop();
		gpu_thread_.join();
	}
	if (gpu_probes_) {
		gpu_probes_->close();
		gpu_probes_.reset();
	}
	{
		std::lock_guard gl(gpu_mu_);
		if (launch_probes_) {
			launch_probes_->close();
			launch_probes_.reset();
		}
	}
	if (reader_.joinable()) {
		reader_.request_stop();
		reader_.join();
	}
	if (rb_) {
		ring_buffer__free(rb_);
		rb_ = nullptr;
	}
	links_.clear();
	unwind_.reset();
	unwind_store_.reset();
	obj_.reset();
}

}  // namespace etrace::agent::offcpu
