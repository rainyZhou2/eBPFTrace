#include "capture/forward.h"

#include <sys/resource.h>

#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <cstdio>
#include <deque>
#include <fstream>
#include <mutex>
#include <optional>
#include <thread>

#include "agent/delivery/flow_control.h"
#include "agent/source/process_scope.h"
#include "capture/batch_tap.h"
#include "capture/forward_queue.h"
#include "platform/digest.h"
#include "platform/hex.h"
#include "platform/sync.h"

namespace etrace::capture {
namespace {
using agent::delivery::Payload;
namespace v1 = causality::v1;
namespace fs = std::filesystem;
using namespace std::chrono;
constexpr uint64_t max_frame = 8 << 20;
size_t lane(Payload kind) {
	return kind == Payload::outcome ? 0 : kind == Payload::facts ? 1 : 2;
}

struct Counters {
	std::atomic<uint64_t> bytes{}, accepted{}, archived{}, published{}, lost{}, failures{};
	std::atomic<uint64_t> durable{}, recovered{}, pending{}, quarantined{}, persistence_failures{}, oldest_ms{};
};

struct Frame {
	Payload kind;
	std::string id;
	std::string bytes;
	uint64_t charge;
	std::unique_ptr<std::promise<ForwardReceipt>> receipt;
	size_t staged = 0;
	void finish(ForwardReceipt result) {
		if (receipt) {
			receipt->set_value(result);
			receipt.reset();
		}
	}
};

pb::CaptureMetadata identity(const ForwardOptions& opts, const agent::FactOptions& facts, const std::string& host,
                             const std::string& version, bool profile, const std::string& proc_root) {
	opts.validate();
	if (!opts.enabled || facts.job_id.empty() || !facts.target_pid)
		throw Error("archive_and_forward requires an explicit target and job");
	std::string boot;
	v1::ExecutionScope scope;
	const auto dir = proc_root + "/" + std::to_string(facts.target_pid);
	if (!(std::ifstream(proc_root + "/sys/kernel/random/boot_id") >> boot) ||
	    !agent::read_process_scope(dir, boot, host, facts.target_pid, scope))
		throw Error("cannot verify archive_and_forward target");
	pb::CaptureMetadata meta;
	meta.set_host_id(host);
	meta.set_tenant(opts.tenant);
	meta.set_job_id(facts.job_id);
	meta.set_run_id(facts.job_id);
	meta.set_session_id(random_hex(16));
	meta.set_build_version(version);
	meta.set_boot_id(boot);
	meta.set_target_pid(facts.target_pid);
	meta.set_process_generation(std::to_string(scope.process().generation()));
	meta.set_scope("pidns:" + std::to_string(scope.pid_namespace()));
	meta.set_effective_policy("archive_and_forward;plan_owner=remote");
	if (profile)
		meta.add_expected_sources("offcpu");
	if (facts.linux_events)
		meta.add_expected_sources("etrace-linux");
	if (!facts.sdk_socket.empty())
		meta.add_expected_sources("sdk");
	return meta;
}
}  // namespace

void decode_fields(config::Fields& f, ForwardOptions& o) {
	auto& h = o.history;
	std::string dir;
	f("enabled", o.enabled)("tenant", o.tenant)("state_dir", dir)("queue_bytes", o.queue_bytes)(
	        "archive_interval", o.archive_interval)("history_bytes", h.history_bytes)(
	        "archive_bytes", h.archive_bytes)("write_bytes_per_second", h.write_bytes_per_second)(
	        "free_space_floor", h.free_space_floor)("wal_bytes_total", h.wal_bytes);
	h.state_dir = dir;
}

void ForwardOptions::validate() const {
	if (!enabled)
		return;
	const auto& h = history;
	const auto& dir = h.state_dir;
	if (tenant.empty() || tenant.size() > 128 || tenant == "." || tenant == ".." ||
	    tenant.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.-") !=
	            tenant.npos ||
	    !dir.is_absolute() || !dir.has_filename() || dir.string().find('\0') != std::string::npos ||
	    dir.lexically_normal() != dir || queue_bytes < (1 << 20) || queue_bytes > (256 << 20) ||
	    archive_interval < 1s || archive_interval > h.history || archive_interval % 1ms != 0s ||
	    h.segment_bytes < (128 << 10) || h.segment_bytes > (64 << 20) ||
	    h.wal_bytes < h.segment_bytes + (16 << 20) || h.wal_bytes > (1ULL << 40) ||
	    h.history_bytes < 2 * h.segment_bytes || h.history_bytes > (1ULL << 40) ||
	    h.archive_bytes < h.segment_bytes || h.archive_bytes > (1ULL << 40) || !h.write_bytes_per_second ||
	    h.write_bytes_per_second > (1ULL << 32) || !h.free_space_floor || h.free_space_floor > (1ULL << 40))
		throw Error("invalid archive_and_forward identity, duration or storage budget");
}

struct ForwardArchive::Impl {
	Impl(const ForwardOptions& opts, const agent::FactOptions& facts, const std::string& host,
	     const std::string& version, bool profile, agent::Deps deps)
	    : options(opts),
	      meta(identity(opts, facts, host, version, profile, deps.proc_root)),
	      proc_dir(deps.proc_root + "/" + std::to_string(meta.target_pid())),
	      history(options.history, meta),
	      durable(options.history, meta),
	      period(options.history, meta, history),
	      log(deps.log.with({{"component", "archive_and_forward"}})) {
		const auto& dir = options.history.state_dir;
		if (fs::space(dir).available < options.history.free_space_floor + 2 * options.history.segment_bytes)
			throw recorder::ArchiveLimit("archive_and_forward free space floor");
		auto c = counters;
		auto& metrics = deps.registry;
		metrics.gauge_func("etrace_agent_mirror_queue_bytes", "Queued and in-flight local bytes",
		                   [c] { return static_cast<double>(c->bytes.load()); });
		metrics.counter_func("etrace_agent_mirror_accepted_total", "Local memory admissions",
		                     [c] { return static_cast<double>(c->accepted.load()); });
		metrics.counter_func("etrace_agent_mirror_durable_total", "Local queue records synced to disk",
		                     [c] { return static_cast<double>(c->durable.load()); });
		metrics.counter_func("etrace_agent_mirror_recovered_total", "Local queue records found at startup",
		                     [c] { return static_cast<double>(c->recovered.load()); });
		metrics.gauge_func("etrace_agent_mirror_pending_bytes",
		                   "Local durable bytes awaiting history confirmation",
		                   [c] { return static_cast<double>(c->pending.load()); });
		metrics.gauge_func("etrace_agent_mirror_oldest_ms", "Oldest pending local record age in milliseconds",
		                   [c] { return static_cast<double>(c->oldest_ms.load()); });
		metrics.counter_func("etrace_agent_mirror_quarantined_total", "Rejected local queue records",
		                     [c] { return static_cast<double>(c->quarantined.load()); });
		metrics.counter_func("etrace_agent_mirror_persistence_failures_total", "Failed local queue writes",
		                     [c] { return static_cast<double>(c->persistence_failures.load()); });
		metrics.counter_func("etrace_agent_mirror_archived_total", "Local records committed to history",
		                     [c] { return static_cast<double>(c->archived.load()); });
		metrics.counter_func("etrace_agent_mirror_published_total", "Sealed local archives",
		                     [c] { return static_cast<double>(c->published.load()); });
		metrics.counter_func("etrace_agent_mirror_lost_total", "Local records rejected or lost",
		                     [c] { return static_cast<double>(c->lost.load()); });
		metrics.counter_func("etrace_agent_mirror_failures_total", "Local history or publication failures",
		                     [c] { return static_cast<double>(c->failures.load()); });
		c->recovered = durable.pending();
		refresh_queue();
		if (period.interrupted()) {
			meta.add_gaps("previous_delivery_uncertain");
			history.mark_gap("previous_delivery_uncertain");
		}
		writer = std::jthread([this](std::stop_token stop) { run(stop, &Impl::consume); });
		publisher = std::jthread([this](std::stop_token stop) { run(stop, &Impl::publish); });
	}

	void run(std::stop_token stop, void (Impl::*worker)(std::stop_token)) noexcept {
		try {
			(this->*worker)(stop);
		} catch (...) {
			++counters->failures;
			failed.store(true);
			if (worker == &Impl::consume)
				reject_pending();
			std::fputs("etrace: local mirror stopped, inspect archive storage before restarting\n", stderr);
		}
	}

	void reject_pending() {
		decltype(queues) left;
		{
			std::lock_guard lock(mu);
			left.swap(queues);
			counters->bytes = 0;
			counters->lost += queued;
			queued = 0;
		}
		for (auto& pending : left)
			for (auto& frame : pending)
				frame.finish(ForwardReceipt::stopped);
	}

	bool offer(Payload kind, std::string_view id, std::string_view bytes,
	           std::unique_ptr<std::promise<ForwardReceipt>> receipt = {}) noexcept {
		try {
			if (bytes.size() > options.queue_bytes || id.size() > 256) {
				++counters->lost;
				return false;
			}
			const auto index = lane(kind);
			const uint64_t cost = sizeof(Frame) + id.size() + bytes.size() + (receipt ? 128 : 0);
			std::unique_lock lock(mu, std::defer_lock);
			const auto until = steady_clock::now() + 2ms;
			while (!lock.try_lock() && steady_clock::now() < until)
				std::this_thread::sleep_for(100us);
			if (!lock || failed.load() || closing || id.empty() || id.size() > 256 || bytes.empty() ||
			    !LiveSchedule::admits(index, counters->bytes.load(), cost, options.queue_bytes, queued)) {
				++counters->lost;
				return false;
			}
			queues[index].push_back({kind, std::string(id), std::string(bytes), cost, std::move(receipt)});
			++queued;
			counters->bytes += cost;
			++counters->accepted;
			wake.notify_one();
			return true;
		} catch (...) {
			++counters->lost;
			return false;
		}
	}

	void refresh_queue() {
		const auto bad = durable.quarantined();
		const auto prior = counters->quarantined.exchange(bad);
		if (bad > prior) {
			counters->lost += bad - prior;
			history.mark_gap("mirror_record_quarantined");
		}
		counters->pending = durable.bytes();
		counters->oldest_ms = durable.oldest_age_ms();
	}

	void drain() {
		if (durable.pending() && steady_clock::now() >= retry_at) {
			const auto before = durable.quarantined();
			try {
				if (durable.deliver(history, duration_cast<milliseconds>(options.archive_interval))) {
					period.committed();
					++counters->archived;
				}
				attempts = 0;
			} catch (const std::exception& e) {
				++counters->failures;
				log.warn("local queue delivery failed", {{"err", e}});
				if (durable.quarantined() == before) {
					if (++attempts >= 3) {
						refresh_queue();
						throw;
					}
					retry_at = steady_clock::now() + 500ms * attempts;
				}
			}
		}
		refresh_queue();
	}

	void stage(Frame& frame, pb::FrameKind kind, const std::string& id, std::string_view bytes, bool final = true,
	           bool partial = false) {
		uint64_t written = 0;
		try {
			written = durable.stage(history, kind, id, bytes);
		} catch (...) {
			++counters->persistence_failures;
			history.mark_gap("mirror_persistence_failed");
			throw;
		}
		++counters->durable;
		counters->pending = durable.bytes();
		++frame.staged;
		if (final)
			frame.finish(partial ? ForwardReceipt::partial : ForwardReceipt::durable);
		try {
			drain();
		} catch (...) {
			history.account_delivery_write(written);
			throw;
		}
		history.account_delivery_write(written);
	}

	void append(Frame& frame) {
		v1::ExecutionScope scope;
		if (!agent::read_process_scope(proc_dir, meta.boot_id(), meta.host_id(), meta.target_pid(), scope) ||
		    std::to_string(scope.process().generation()) != meta.process_generation() ||
		    "pidns:" + std::to_string(scope.pid_namespace()) != meta.scope())
			throw Error("archive_and_forward target identity changed");
		const auto limit = std::min(max_frame, options.history.segment_bytes - 4096);
		if (frame.kind == Payload::profile && frame.bytes.size() > limit) {
			etrace::v1::Batch batch;
			if (!batch.ParseFromString(frame.bytes) || batch.id() != frame.id)
				throw Error("invalid mirrored batch");
			size_t lost = 0;
			auto parts = agent::delivery::split_batch(batch, limit, lost);
			counters->lost += lost;
			if (parts.empty())
				throw Error("empty mirrored split batch");
			for (size_t i = 0; i < parts.size(); ++i) {
				const auto& part = parts[i].batch();
				stage(frame, pb::BATCH, part.id(), part.SerializeAsString(), i + 1 == parts.size(),
				      lost != 0);
			}
		} else if (frame.kind == Payload::outcome) {
			v1::PlanOutcome receipt;
			if (!receipt.ParseFromString(frame.bytes) || receipt.job_id() != meta.job_id() ||
			    receipt.host() != meta.host_id() || receipt.plan_id() != frame.id)
				throw Error("invalid mirrored plan outcome");
			pb::PlanJournal row;
			row.set_plan_id(receipt.plan_id());
			row.set_correction_seq(receipt.delivery_revision());
			row.set_event_kind(receipt.state());
			row.set_outcome(frame.bytes);
			*row.mutable_active_probes() = receipt.active_probes();
			const auto key = sha256_hex(frame.id + "/" + receipt.state() + "/" +
			                            std::to_string(receipt.delivery_revision()));
			stage(frame, pb::PLAN_JOURNAL, key, row.SerializeAsString());
		} else if (frame.kind == Payload::facts) {
			stage(frame, pb::FACT_BATCH, frame.id, frame.bytes);
		} else {
			stage(frame, pb::BATCH, frame.id, frame.bytes);
		}
	}

	void seal() {
		if (counters->lost)
			history.mark_gap("mirror_delivery_loss");
		try {
			period.seal(history);
		} catch (const recorder::ArchiveLimit& e) {
			++counters->failures;
			log.warn("local mirror pin deferred", {{"err", e}});
		}
	}

	void consume(std::stop_token stop) {
		auto next = steady_clock::now() + options.archive_interval;
		while (true) {
			std::optional<Frame> frame;
			{
				std::unique_lock lock(mu);
				const auto tick = durable.pending() ? std::min(next, retry_at) : next;
				wake.wait_until(lock, stop, tick, [&] { return queued != 0; });
				if (stop.stop_requested() &&
				    (steady_clock::now() >= deadline ||
				     (!queued && (!durable.pending() || steady_clock::now() < retry_at))))
					break;
				while (queued) {
					auto& stream = queues[order.next()];
					if (!stream.empty()) {
						frame = std::move(stream.front());
						stream.pop_front();
						--queued;
						break;
					}
				}
			}
			if (frame) {
				try {
					append(*frame);
				} catch (const std::exception& e) {
					frame->finish(frame->staged ? ForwardReceipt::partial : ForwardReceipt::failed);
					if (attempts >= 3)
						throw;
					++counters->lost;
					if (++counters->failures == 1)
						log.error("local mirror write failed", {{"err", e}});
				}
				counters->bytes -= frame->charge;
			}
			drain();
			if (steady_clock::now() >= next) {
				seal();
				next = steady_clock::now() + options.archive_interval;
			}
		}
		seal();
	}

	void publish(std::stop_token stop) {
		if (::setpriority(PRIO_PROCESS, 0, 10))
			log.warn("local archive priority unchanged");
		agent::delivery::FlowControl control(std::min(options.archive_interval, Duration(5s)));
		uint64_t lost = 0;
		while (sleep_for(stop, 200ms)) {
			try {
				const auto current = counters->lost.load();
				const auto pressure =
				        std::max(static_cast<double>(counters->bytes.load()) / options.queue_bytes,
				                 static_cast<double>(counters->pending.load()) /
				                         (options.history.wal_bytes - options.history.segment_bytes));
				const auto level =
				        control.update(steady_clock::now(), pressure, current != lost, false);
				lost = current;
				if (level != agent::delivery::Pressure::normal || counters->oldest_ms.load() >= 10000)
					continue;
				for (const auto& id : history.ready()) {
					if (stop.stop_requested())
						return;
					std::vector<std::string> gaps(meta.gaps().begin(), meta.gaps().end());
					if (counters->lost)
						gaps.emplace_back("mirror_delivery_loss");
					if (counters->bytes || counters->pending)
						gaps.emplace_back("mirror_delivery_pending");
					history.publish(id, std::move(gaps), seal_windows, stop);
					++counters->published;
					break;
				}
			} catch (const std::exception& e) {
				if (stop.stop_requested())
					return;
				++counters->failures;
				log.warn("local archive unavailable", {{"err", e}});
				if (!sleep_for(stop, 1s))
					return;
			}
		}
	}

	void close() {
		{
			std::lock_guard lock(mu);
			if (closing)
				return;
			closing = true;
			deadline = steady_clock::now() + 500ms;
		}
		publisher.request_stop();
		writer.request_stop();
		writer.join();
		publisher.join();
		reject_pending();
		if (counters->lost || counters->failures || counters->pending) {
			log.warn("local mirror incomplete",
			         {{"lost", counters->lost.load()}, {"failures", counters->failures.load()}});
		} else {
			try {
				period.close();
			} catch (const std::exception& e) {
				log.warn("local mirror shutdown marker retained", {{"err", e}});
			}
		}
	}

	ForwardOptions options;
	pb::CaptureMetadata meta;
	std::string proc_dir;
	recorder::History history;
	ForwardQueue durable;
	ForwardPeriod period;
	steady_clock::time_point retry_at{};
	unsigned attempts = 0;
	log::Logger log;
	std::shared_ptr<Counters> counters = std::make_shared<Counters>();
	std::mutex mu;
	std::atomic<bool> failed{false};
	std::condition_variable_any wake;
	std::array<std::deque<Frame>, 3> queues;
	LiveSchedule order;
	size_t queued = 0;
	bool closing = false;
	steady_clock::time_point deadline{};
	std::jthread writer, publisher;
};

ForwardArchive::ForwardArchive(const ForwardOptions& options, const agent::FactOptions& facts, const std::string& host,
                               const std::string& version, bool profile, agent::Deps deps)
    : impl_(std::make_unique<Impl>(options, facts, host, version, profile, deps)) {}

ForwardArchive::~ForwardArchive() {
	close();
}

void ForwardArchive::close() {
	impl_->close();
}

void ForwardArchive::offer(Payload kind, std::string_view id, std::string_view bytes) noexcept {
	impl_->offer(kind, id, bytes);
}

std::optional<std::future<ForwardReceipt>> ForwardArchive::submit(Payload kind, std::string_view id,
                                                                  std::string_view bytes) {
	auto request = std::make_unique<std::promise<ForwardReceipt>>();
	auto receipt = request->get_future();
	if (!impl_->offer(kind, id, bytes, std::move(request)))
		return std::nullopt;
	return receipt;
}

ForwardStats ForwardArchive::stats() const {
	const auto& c = *impl_->counters;
	return {c.bytes,     c.accepted, c.archived,    c.published,           c.lost, c.failures, c.durable,
	        c.recovered, c.pending,  c.quarantined, c.persistence_failures};
}

}  // namespace etrace::capture
