#include "capture/session.h"

#include <fcntl.h>
#include <poll.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <unistd.h>

#include <algorithm>
#include <cmath>
#include <fstream>
#include <semaphore>
#include <thread>

#include "agent/delivery/flow_control.h"
#include "agent/freeze_file.h"
#include "agent/policy/host_monitor.h"
#include "agent/policy/node_budget.h"
#include "agent/processor/container.h"
#include "agent/processor/symbolize.h"
#include "agent/source/offcpu/source.h"
#include "agent/source/process_scope.h"
#include "agent/source/time_sync.h"
#include "capture/control.h"
#include "doctor/checks.h"
#include "platform/hex.h"
#include "platform/lifecycle.h"
#include "platform/sync.h"
#include "recorder/history.h"
#include "toolkit/run_inventory.h"

namespace etrace::capture {
namespace {
namespace fs = std::filesystem;
namespace v1 = causality::v1;
using Clock = std::chrono::steady_clock;
using recorder::io::File;

void private_directory(const fs::path& path) {
	if (path.empty() || path == path.root_path())
		throw Error("private capture directory required");
	for (fs::path current; const auto& component : path) {
		current /= component;
		struct stat info{};
		if (::lstat(current.c_str(), &info) < 0 && errno == ENOENT) {
			if (::mkdir(current.c_str(), 0700) < 0 && errno != EEXIST)
				recorder::io::fail("create capture directory");
		}
		if (::lstat(current.c_str(), &info) < 0 || !S_ISDIR(info.st_mode) ||
		    (current == path && (info.st_uid != geteuid() || (info.st_mode & 0077))))
			throw Error("capture directory must be private, owned and free of symbolic links");
	}
}

class Target {
public:
	Target(const std::string& proc, pb::CaptureMetadata& meta)
	    : pid_(meta.target_pid()), dir_(proc + "/" + std::to_string(pid_)) {
		std::string boot;
		if (!(std::ifstream(proc + "/sys/kernel/random/boot_id") >> boot))
			throw Unavailable("boot identity unavailable");
		meta.set_boot_id(boot);
		if (pid_) {
			pidfd_ = File(static_cast<int>(::syscall(SYS_pidfd_open, pid_, 0)));
			v1::ExecutionScope scope;
			if (!agent::read_process_scope(dir_, boot, meta.host_id(), pid_, scope) ||
			    ::stat((dir_ + "/exe").c_str(), &exe_) < 0)
				throw Unavailable("cannot verify target PID, namespace and executable");
			generation_ = scope.process().generation();
			pidns_ = scope.pid_namespace();
			meta.set_process_generation(std::to_string(generation_));
			meta.set_scope("pidns:" + std::to_string(pidns_));
		} else {
			meta.set_scope("all");
		}
		if (!valid())
			throw Unavailable("target identity changed");
		fs::path root = "/run/etrace/captures";
		private_directory(root);
		auto lock = [&](const std::string& name, int mode) {
			File f(::open((root / name).c_str(), O_CREAT | O_NOFOLLOW | O_RDWR | O_CLOEXEC, 0600));
			if (::flock(f.get(), mode | LOCK_NB))
				throw Unavailable(
				        "target is already being recorded, request an authorized snapshot instead");
			return f;
		};
		all_ = lock("host.lock", pid_ ? LOCK_SH : LOCK_EX);
		if (pid_)
			process_ = lock(std::to_string(pid_) + ".lock", LOCK_EX);
	}
	uint64_t generation() const { return generation_; }
	bool valid() const {
		if (!pid_)
			return true;
		struct stat exe{}, ns{};
		pollfd peer{pidfd_.get(), POLLIN, 0};
		return ::poll(&peer, 1, 0) == 0 && agent::birth_ns(dir_) == generation_ &&
		       ::stat((dir_ + "/ns/pid").c_str(), &ns) == 0 && ns.st_ino == pidns_ &&
		       ::stat((dir_ + "/exe").c_str(), &exe) == 0 && exe.st_dev == exe_.st_dev &&
		       exe.st_ino == exe_.st_ino;
	}

private:
	uint32_t pid_;
	std::string dir_;
	File pidfd_, all_, process_;
	uint64_t generation_ = 0, pidns_ = 0;
	struct stat exe_{};
};

class LocalDelivery final : public agent::delivery::Facts {
public:
	LocalDelivery(Append append, size_t limit, LocalPlanStore* plans)
	    : append_(std::move(append)), limit_(limit), plans_(plans) {}
	int payload_limit() const override { return limit_; }
	agent::delivery::Destination destination() const override { return agent::delivery::Destination::history; }
	v1::ContractCapabilities capabilities(std::stop_token) override {
		v1::ContractCapabilities result;
		result.set_contract_revision(1);
		for (auto tag : {v1::Event::kCoverageManifest, v1::Event::kGroupMembership, v1::Event::kStorageIo,
		                 v1::Event::kWorkloadPhase, v1::Event::kBatchMembership, v1::Event::kTopologyBinding})
			result.add_payload_tags(tag);
		return result;
	}
	void export_facts(std::stop_token stop, const v1::FactBatch& batch) override {
		if (stop.stop_requested())
			throw Error("fact delivery cancelled");
		try {
			append_(pb::FACT_BATCH, batch.SerializeAsString(), batch.batch_id(), "facts");
			if (plans_)
				plans_->committed(batch);
		} catch (const recorder::Conflict& e) {
			throw agent::PermanentError(e.what());
		}
	}
	v1::PlanAssignment poll_plan(std::stop_token, const v1::PlanRequest& request) override {
		return plans_ ? plans_->current(request) : v1::PlanAssignment{};
	}
	void report_outcome(std::stop_token, const v1::PlanOutcome& receipt) override {
		if (!plans_)
			throw agent::PermanentError("plan outcomes require configured local policy");
		plans_->outcome(receipt);
	}

private:
	Append append_;
	int limit_;
	LocalPlanStore* plans_;
};

pb::CaptureMetadata identity(const std::string& host, const std::string& tenant, const std::string& job, uint32_t pid,
                             const std::string& version) {
	pb::CaptureMetadata meta;
	meta.set_host_id(host);
	meta.set_job_id(job);
	meta.set_tenant(tenant);
	meta.set_target_pid(pid);
	meta.set_session_id(random_hex(16));
	meta.set_run_id(meta.session_id());
	meta.set_build_version(version);
	meta.add_expected_sources("offcpu");
	return meta;
}

void preflight(const agent::Deps& deps, uint32_t pid) {
	auto checks = doctor::preflight(doctor::probe_host(deps.proc_root, pid));
	for (const auto& c : checks)
		if (c.status == doctor::Status::fail)
			throw Unavailable(c.name + ": " + c.detail);
}

void bind_inventory(const Request& r, pb::CaptureMetadata& meta) {
	if (r.run_manifest.empty())
		return;
	auto run = toolkit::read_inventory(r.run_manifest);
	const auto& entry = run.at(r.rank);
	if (entry.host_id != meta.host_id() || run.job_id != meta.job_id() || run.tenant != meta.tenant() ||
	    (!entry.boot_id.empty() && entry.boot_id != meta.boot_id()) ||
	    (!entry.process_generation.empty() && entry.process_generation != meta.process_generation()))
		throw Unavailable("rank identity disagrees with run inventory");
	if (!entry.device.empty()) {
		bool found = false;
		const fs::path gpu = "/proc/driver/nvidia/gpus";
		std::error_code ec;
		for (const auto& item : fs::directory_iterator(gpu, ec)) {
			std::ifstream info(item.path() / "information");
			std::string line;
			while (std::getline(info, line))
				if (line.starts_with("GPU UUID:") && line.find_first_not_of(" \t", 9) != line.npos &&
				    toolkit::same_gpu(std::string_view(line).substr(line.find_first_not_of(" \t", 9)),
				                      entry.device))
					found = true;
		}
		if (!found)
			throw Unavailable("rank device is not present in local NVIDIA inventory");
		meta.add_gaps(toolkit::kUnverifiedDeviceProcess);
	}
	meta.set_inventory_digest(run.digest);
	meta.set_rank(r.rank);
	meta.set_run_id(run.run_id);
}

class ResourceMeter {
public:
	ResourceMeter(agent::offcpu::Source& source, agent::FactRuntime& facts, agent::policy::HostBudget* host,
	              recorder::History* history, const agent::policy::Traffic& traffic)
	    : source_(source),
	      facts_(facts),
	      offcpu_(source.runtime_stats()),
	      linux_(facts.linux_usage()),
	      host_(host),
	      history_(history),
	      written_(history ? history->stats().write_bytes : 0),
	      traffic_(traffic) {
		if (host)
			previous_ = agent::policy::process_counters(traffic);
	}

	bool over_limit(const agent::FactOptions& options, agent::policy::NodeBudget* budget, RuntimeSample& sample) {
		const auto current = Clock::now();
		if (current - last_ < 1s)
			return limited_;
		const auto elapsed = std::chrono::duration<double>(current - last_).count();
		const auto cpu = agent::policy::process_cpu_seconds();
		const auto offcpu = source_.runtime_stats();
		const auto linux_usage = facts_.linux_usage();
		sample.cpu_cores = cpu > 0 && cpu >= cpu_ ? (cpu - cpu_) / elapsed : -1;
		const auto ratio = options.linux_events ? linux_usage.runtime_ratio(linux_) : std::optional<double>(0);
		sample.bpf_cores = -1;
		if (ratio && offcpu.run_cnt > offcpu_.run_cnt && offcpu.run_time_ns >= offcpu_.run_time_ns)
			sample.bpf_cores = *ratio + (offcpu.run_time_ns - offcpu_.run_time_ns) / 1e9 / elapsed;
		last_ = current;
		offcpu_ = offcpu;
		linux_ = linux_usage;
		cpu_ = cpu;
		sample.map_bytes = source_.map_bytes() + linux_usage.map_bytes;
		const long page = ::sysconf(_SC_PAGESIZE);
		uint64_t total = 0, resident = 0;
		sample.rss_bytes = page > 0 && (std::ifstream("/proc/self/statm") >> total >> resident) &&
		                                   resident <= UINT64_MAX / page
		                           ? resident * page
		                           : 0;
		auto millis = [](double cores) {
			return static_cast<uint64_t>(std::ceil(std::clamp(cores, 0.0, 1000000.0) * 1000));
		};
		const agent::policy::SessionResources measured{.rss_bytes = sample.rss_bytes,
		                                               .map_bytes = sample.map_bytes,
		                                               .cpu_millis = millis(sample.cpu_cores),
		                                               .bpf_cpu_millis = millis(sample.bpf_cores)};
		if (budget)
			budget->observe(measured);
		if (host_) {
			const auto bytes = history_ ? history_->stats().write_bytes : 0;
			const auto rate = bytes < written_
			                          ? UINT64_MAX
			                          : static_cast<uint64_t>(std::ceil(
			                                    static_cast<long double>(bytes - written_) / elapsed));
			written_ = bytes;
			auto now = agent::policy::process_counters(traffic_);
			const auto usage = agent::policy::rates(*previous_, now);
			previous_ = now;
			sample.host_budget = host_->observe(usage.peak({measured, rate}));
			action_ = pressure_.update(now.at, sample.host_budget);
		}
		limited_ = action_ != agent::policy::HostAction::normal || !sample.rss_bytes || sample.cpu_cores < 0 ||
		           (budget && !budget->committed().exceeds(agent::policy::reservation(options)).empty());
		return limited_;
	}

	bool withdrawn() const { return action_ == agent::policy::HostAction::withdraw; }

private:
	agent::offcpu::Source& source_;
	agent::FactRuntime& facts_;
	Clock::time_point last_ = Clock::now();
	double cpu_ = agent::policy::process_cpu_seconds();
	agent::offcpu::BpfObject::RuntimeStats offcpu_;
	agent::linux_source::Usage linux_;
	agent::policy::HostBudget* host_;
	recorder::History* history_;
	uint64_t written_;
	const agent::policy::Traffic& traffic_;
	std::optional<agent::policy::ProcessCounters> previous_;
	agent::policy::HostPressure pressure_;
	agent::policy::HostAction action_ = agent::policy::HostAction::normal;
	bool limited_ = false;
};

void clock_sample(const pb::CaptureMetadata&, agent::FactRuntime&, const Append&);

struct CaptureSession {
	agent::offcpu::Source& source;
	agent::ProcessorChain& processors;
	agent::FactRuntime& facts;
	BatchTap& tap;
	const Target& target;
	const agent::FactOptions& options;
	const pb::CaptureMetadata& meta;
	log::Logger log;
	LocalPlanStore* plans = nullptr;
	ControlServer* server = nullptr;
	const LocalConfig* config = nullptr;
	agent::policy::NodeBudget* budget = nullptr;
	agent::policy::HostBudget* host = nullptr;
	recorder::History* history = nullptr;
	bool target_lost = false, clock_gap = false, withdrawn = false;

	doctor::Window run(std::stop_token stop, Duration interval, Duration duration, const Append& append) {
		model::Resource resource{meta.host_id(), meta.session_id(), meta.build_version(), {}};
		agent::policy::Traffic traffic;
		doctor::Session session{source, processors, tap, resource};
		if (server)
			session.barrier = &server->profile_barrier();
		session.interval = interval;
		session.skip_pid = getpid();
		session.log = log;
		session.valid_target = [&] { return target.valid(); };
		session.blocked = [&] { return source.blocked(); };
		session.observe = [&](model::Batch& batch) {
			if (host)
				traffic.events.fetch_add(batch.events.size() + batch.offcpu.size());
			batch.id = random_hex(16);
			batch.evidence_job = meta.job_id();
			facts.observe(batch);
		};
		doctor::Window window;
		lifecycle::FuncComponent profile("offcpu", [&](std::stop_token token) {
			window = session.run(token, duration);
			if (target.valid())
				tap.open_waits(window, resource);
		});
		lifecycle::FuncComponent clocks("clock-evidence", [&](std::stop_token token) {
			while (sleep_for(token, 5s)) {
				try {
					clock_sample(meta, facts, append);
				} catch (const recorder::ArchiveLimit&) {
					if (!clock_gap)
						log.warn("clock evidence dropped by recorder budget");
					clock_gap = true;
				}
			}
		});
		lifecycle::FuncComponent monitor("capture-monitor", [&](std::stop_token token) {
			agent::delivery::FlowControl pressure(options.probe_cooldown);
			uint64_t lost = 0;
			RuntimeSample sample;
			std::optional<ResourceMeter> meter;
			if (config || host)
				meter.emplace(source, facts, host, history, traffic);
			if (host) {
				sample.host_budget = host->observe({});
				if (server)
					server->update(sample);
			}
			while (sleep_for(token, 200ms)) {
				if (!target.valid()) {
					target_lost = true;
					if (plans)
						plans->cancel();
					log.warn("target exited or changed identity");
					return;
				}
				if (!meter)
					continue;
				const bool limited =
				        meter->over_limit(config ? config->facts : options, budget, sample);
				if (meter->withdrawn()) {
					withdrawn = true;
					log.warn("capture withdrawn by host budget",
					         {{"dimension", std::string(sample.host_budget.bottleneck)}});
					if (config)
						throw Error("resident capture withdrawn by host budget");
					return;
				}
				if (!config) {
					source.delivery_pressure(limited);
					facts.delivery_limit(
					        std::max(1u, options.events_per_second / (limited ? 8 : 1)));
					continue;
				}
				const auto current = facts.delivery_losses() + tap.lost();
				const bool kill = agent::freeze_state(options.kill_file) != agent::FreezeState::active;
				const auto backlog = facts.spool_bytes();
				const auto window =
				        std::min<uint64_t>(config->fact_wal(), config->recorder.write_bytes_per_second);
				const auto level = pressure.update(
				        Clock::now(), static_cast<double>(backlog) / window, limited || current != lost,
				        kill || fs::space(config->recorder.state_dir).available <
				                        config->recorder.free_space_floor);
				lost = current;
				const bool overloaded = level != agent::delivery::Pressure::normal;
				source.delivery_pressure(overloaded);
				tap.defer_profile(backlog > window / 2);
				const bool throttled = level == agent::delivery::Pressure::throttle;
				const auto limit =
				        overloaded
				                ? std::max<uint32_t>(1, options.events_per_second / (throttled ? 2 : 8))
				                : options.events_per_second;
				facts.delivery_limit(limit);
				plans->pressure(overloaded ||
				                (options.require_bpf_measurement && sample.bpf_cores < 0));
				sample.pressure = !overloaded ? "normal" : throttled ? "throttle" : "degraded";
				sample.sample_percent = source.sample_percent();
				sample.linux_limit = options.linux_events ? limit : 0;
				server->update(sample);
				if (level == agent::delivery::Pressure::protected_stop)
					throw Error("local capture stopped by emergency control or low disk space");
			}
		});
		lifecycle::FuncComponent collect("fact-collect", [&](auto t) { facts.collect(t); });
		lifecycle::FuncComponent ship("fact-archive", [&](auto t) { facts.ship(t); });
		lifecycle::FuncComponent sdk("sdk", [&](auto t) { facts.receive(t); });
		lifecycle::FuncComponent coverage("coverage", [&](auto t) { facts.receive_stalls(t); });
		lifecycle::FuncComponent adaptive("probe-control", [&](auto t) { facts.control(t); });
		lifecycle::FuncComponent plan("local-plan", [&](auto t) { plans->work(t); });
		lifecycle::FuncComponent control("capture-control", [&](auto t) { server->serve(t, facts); });
		lifecycle::FuncComponent publish("snapshot-publisher", [&](auto t) { server->publish(t, facts); });
		std::vector<lifecycle::Component*> workers{&profile, &monitor, &collect, &ship, &clocks};
		if (!options.sdk_socket.empty())
			workers.push_back(&sdk);
		if (!options.trusted_stall_socket.empty())
			workers.push_back(&coverage);
		if (options.adaptive)
			workers.insert(workers.end(), {&adaptive, &plan});
		if (server)
			workers.insert(workers.end(), {&control, &publish});
		facts.publish_capabilities(stop);
		// On 5.15 each perf uprobe can wait for an RCU grace period. Closers run in reverse:
		// stop event production and drain the WAL before detaching the profile probes.
		const auto shutdown = source.gpu_libraries_probed() ? 60s : 20s;
		lifecycle::run(stop, shutdown, workers,
		               {[&] { source.close(); },
		                [&] {
			                std::stop_source deadline;
			                std::jthread watchdog([&](std::stop_token token) {
				                if (sleep_for(token, 10s))
					                deadline.request_stop();
			                });
			                facts.drain(deadline.get_token());
		                },
		                [&] { facts.finish(); },
		                [&] {
			                if (plans)
				                plans->cancel();
		                }});
		return window;
	}
};

void start_source(agent::offcpu::Source& source, bool require_gpu) {
	try {
		source.start();
		if (require_gpu) {
			source.sync_gpu_probes();
			if (!source.gpu_libraries_probed())
				throw Error("required GPU wait probes unavailable");
		}
	} catch (const std::exception& e) {
		throw Unavailable(std::string("start off-CPU probes: ") + e.what());
	}
}

pb::ClockEvidence clock_anchor(const pb::CaptureMetadata& meta, const agent::TimeSync& sync, uint64_t epoch) {
	pb::ClockEvidence clock;
	clock.set_host_id(meta.host_id());
	clock.set_boot_id(meta.boot_id());
	clock.set_source(sync.source);
	clock.set_epoch(epoch);
	const auto mono = Clock::now();
	clock.set_unix_ns(unix_nano(now()));
	const auto width = Clock::now() - mono;
	clock.set_monotonic_ns(std::chrono::duration_cast<Duration>(mono.time_since_epoch() + width / 2).count());
	clock.set_offset_ns(sync.offset_ns);
	clock.set_error_ns(sync.error_ns + std::chrono::duration_cast<Duration>(width).count() / 2);
	clock.set_synchronized(sync.synced);
	return clock;
}

void clock_sample(const pb::CaptureMetadata& meta, agent::FactRuntime& facts, const Append& append) {
	const auto t = facts.telemetry();
	const auto clock =
	        clock_anchor(meta, {t.clock_source(), t.clock_synced(), t.clock_offset_ns(), t.clock_error_ns()},
	                     t.calibration_epoch());
	append(pb::CLOCK_EVIDENCE, clock.SerializeAsString(), random_hex(16), "clock");
}
}  // namespace

std::unique_ptr<agent::delivery::Facts> local_delivery(Append append, size_t limit, LocalPlanStore* plans) {
	if (!append || limit < agent::FactPipelineConfig::min_batch_bytes || limit > (8 << 20))
		throw Error("invalid local delivery target");
	return std::make_unique<LocalDelivery>(std::move(append), limit, plans);
}

Result record(std::stop_token stop, const Request& r, agent::Deps deps, agent::ProcessorChain& processors,
              storage::Writer* downstream) {
	const auto pid = r.profile.target_pid;
	preflight(deps, pid);
	auto meta = identity(r.host, r.tenant, r.job, r.profile.target_pid, r.version);
	Target target(deps.proc_root, meta);
	bind_inventory(r, meta);
	agent::FactOptions options;
	options.job_id = r.job;
	options.target_pid = pid;
	options.linux_events = pid != 0;
	options.clock_mode = "kernel";
	options.sdk_socket = r.sdk_socket;
	if (!r.sdk_socket.empty())
		options.sdk_peer_pid = pid;
	auto profile = r.profile;
	std::optional<agent::policy::HostBudget> host;
	if (r.host_budget.enabled()) {
		constrain_profile(r.host_budget, r.interval, profile, &options);
		host.emplace(r.host_budget, recorder::scope_key(meta), agent::policy::HostResources{});
	}
	options.validate();
	if (options.linux_events)
		meta.add_expected_sources("etrace-linux");
	if (!r.sdk_socket.empty())
		meta.add_expected_sources("sdk");
	meta.set_requested_policy(std::format("duration={};sample={};chain={};unwind={};min_block={}",
	                                      format_duration(r.duration), r.profile.sample_percent,
	                                      r.profile.chain_depth, r.profile.unwind.mode,
	                                      format_duration(r.profile.min_block)));
	const fs::path wal = r.out + ".wal";
	if (fs::exists(r.out) || fs::exists(wal))
		throw Error("archive or pending capture WAL already exists");
	recorder::ArchiveWriter writer(r.out, meta);
	profile.target_birth_ns = target.generation();
	if (!host) {
		profile.stack_rate = profile.max_events_per_interval;
		profile.trace_rate = std::max<uint32_t>(1, profile.stack_rate / 4);
	}
	agent::offcpu::Source source(profile, deps);
	// Probe attachment can take seconds while the first scheduler events are already buffered.
	auto sync = agent::read_sync(options.clock_mode, options.clock_file, unix_nano(now()));
	sync.error_ns += options.clock_error_ns;
	const auto initial = clock_anchor(meta, sync, causality::ClockCalibration{}.epoch);
	start_source(source, r.require_gpu);
	if (::mkdir(wal.c_str(), 0700))
		recorder::io::fail("create capture WAL");
	std::binary_semaphore writer_gate(1);
	RecordLedger ledger(writer);
	Append append = [&](pb::FrameKind kind, std::string_view raw, const auto& id, const auto& stream) {
		if (!writer_gate.try_acquire_for(5s))
			throw recorder::ArchiveLimit("capture writer stalled");
		struct Release {
			std::binary_semaphore& gate;
			~Release() { gate.release(); }
		} guard{writer_gate};
		ledger.append(kind, raw, id, stream);
	};
	constexpr int limit = 8 << 20;
	append(pb::CLOCK_EVIDENCE, initial.SerializeAsString(), random_hex(16), "clock");
	std::unique_ptr<telemetry::Registry> measurements;
	auto make_facts = [&] {
		measurements = std::make_unique<telemetry::Registry>(false);
		return std::make_unique<agent::FactRuntime>(options, local_delivery(append, limit, nullptr), r.host,
		                                            wal.string(), 64 << 20, backoff::Policy{},
		                                            agent::Deps{deps.log, *measurements, deps.proc_root});
	};
	std::unique_ptr<agent::FactRuntime> facts;
	try {
		facts = make_facts();
	} catch (const Error& e) {
		if (!options.linux_events || r.require_linux ||
		    !std::string_view(e.what()).starts_with("linux events:"))
			throw Unavailable(e.what());
		deps.log.warn("optional Linux events unavailable", {{"err", e}});
		options.linux_events = false;
		writer.metadata().add_missing_sources("etrace-linux");
		writer.metadata().add_gaps("linux_events_unavailable");
		facts = make_facts();
	}
	writer.metadata().set_effective_policy(std::format("linux={};unwind={};state={}", options.linux_events,
	                                                   source.unwind_mode(), source.state_store()));
	BatchTap tap(append, limit, downstream);
	CaptureSession session{source, processors, *facts, tap, target, options, meta, deps.log};
	session.host = host ? &*host : nullptr;
	clock_sample(meta, *facts, append);
	Result result;
	result.window = session.run(stop, r.interval, r.duration, append);
	clock_sample(meta, *facts, append);
	auto& final = writer.metadata();
	if (session.withdrawn)
		final.add_gaps("host_budget_withdrawn");
	final.set_interrupted(stop.stop_requested() || session.withdrawn);
	if (final.interrupted())
		final.add_gaps("interrupted");
	if (session.clock_gap)
		final.add_gaps("clock_evidence_incomplete");
	if (session.target_lost || !target.valid())
		final.add_gaps("target_identity_lost");
	for (const auto& check : doctor::runtime_checks(deps.registry.gather()))
		if (check.status != doctor::Status::ok &&
		    std::ranges::find(final.gaps(), check.name) == final.gaps().end())
			final.add_gaps(check.name);
	ledger.seal(tap.lost(), facts->delivery_losses());
	result.partial = final.gaps_size() != 0 || !final.reason().empty();
	result.digest = writer.finish();
	facts.reset();
	for (const auto& entry : fs::directory_iterator(wal)) {
		if (entry.is_directory() && fs::is_empty(entry))
			fs::remove(entry);
	}
	if (fs::is_empty(wal))
		fs::remove(wal);
	return result;
}

void local_agent(std::stop_token stop, const LocalConfig& c, const std::string& version, agent::Deps deps) {
	const auto pid = c.facts.target_pid;
	preflight(deps, pid);
	auto meta = identity(c.host_id, c.tenant, c.facts.job_id, pid, version);
	Target target(deps.proc_root, meta);
	meta.set_run_id(c.facts.job_id);
	meta.set_requested_policy(c.digest);
	meta.set_effective_policy(std::format("sample={};chain={};min_block={};gpu_wait={};launches={}",
	                                      c.baseline.sample_percent, c.baseline.chain_depth,
	                                      format_duration(c.baseline.min_block), c.baseline.gpu_host_wait,
	                                      c.baseline.gpu_launches));
	if (c.facts.linux_events)
		meta.add_expected_sources("etrace-linux");
	if (!c.facts.sdk_socket.empty())
		meta.add_expected_sources("sdk");
	auto options = c.facts;
	options.max_export_bytes_per_second = c.recorder.write_bytes_per_second;
	const auto reservation = agent::policy::reservation(options);
	agent::policy::NodeBudget budget(reservation);
	auto generation = budget.acquire(meta.session_id(), reservation);
	if (agent::freeze_state(options.kill_file) != agent::FreezeState::active)
		throw Unavailable("local capture frozen");
	std::optional<agent::policy::HostBudget> host;
	if (c.host_budget.enabled())
		host.emplace(c.host_budget, recorder::scope_key(meta), c.host_demand());
	private_directory(c.recorder.state_dir);
	auto& r = c.recorder;
	if (fs::space(r.state_dir).available < r.free_space_floor + r.working_bytes + r.segment_bytes * 2)
		throw recorder::ArchiveLimit("insufficient disk for minimum history and workspace");
	recorder::History history(r, meta);
	LocalPlanStore plans(c, history, deps.log, meta);
	Append append = [&](auto kind, auto bytes, const auto& id, const auto& stream) {
		history.append(kind, bytes, id, stream);
	};
	BatchTap tap(append, c.frame_limit(), nullptr, ProfileMode::best_effort);
	ControlServer control(c, meta, history, plans, tap, deps.log, &deps.registry);
	auto profile = c.profile();
	profile.target_birth_ns = target.generation();
	agent::offcpu::Source source(profile, deps);
	start_source(source, false);
	agent::ProcessorChain processors;
	processors.add(std::make_unique<agent::container::Processor>(deps.proc_root, agent::container::Options{}));
	processors.add(agent::symbolize::Processor::from_options({}, deps));
	const auto wal = r.state_dir / "delivery" / recorder::scope_key(meta);
	private_directory(wal);
	options.max_map_bytes -= source.map_bytes();
	agent::FactRuntime facts(options, local_delivery(append, c.frame_limit(), &plans), c.host_id, wal.string(),
	                         c.fact_wal(), backoff::Policy{.initial = 50ms, .max = 500ms}, deps);
	clock_sample(meta, facts, append);
	CaptureSession session{source,
	                       processors,
	                       facts,
	                       tap,
	                       target,
	                       options,
	                       meta,
	                       deps.log,
	                       &plans,
	                       &control,
	                       &c,
	                       &budget,
	                       host ? &*host : nullptr,
	                       host ? &history : nullptr};
	deps.log.info("local capture started", {{"job", options.job_id}, {"config_digest", c.digest}});
	session.run(stop, c.baseline.interval, 24h * 3650, append);
	try {
		clock_sample(meta, facts, append);
	} catch (const recorder::ArchiveLimit& e) {
		deps.log.warn("final clock evidence unavailable", {{"err", e}});
	}
	if (!budget.release(meta.session_id(), generation))
		throw Error("node budget generation mismatch");
	if (session.target_lost)
		throw Unavailable("target identity changed, capture stopped");
}

}  // namespace etrace::capture
