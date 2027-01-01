#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <future>
#include <latch>
#include <stop_token>
#include <string>
#include <thread>
#include <vector>

#include "app/graph_worker.h"
#include "graph_worker/adaptive_poll.h"
#include "graph_worker/batch.h"
#include "graph_worker/lease.h"
#include "graph_worker/read_coalescer.h"
#include "graph_worker/request_trace.h"
#include "graph_worker/wake_hint.h"
#include "graph_worker/worker.h"
#include "platform/config.h"
#include "storage/causality.h"
#include "storage/window_stream.h"

namespace etrace::causality {
namespace {
using namespace std::chrono_literals;

TEST(WorkerRequestTrace, MergesParallelSpanUnionComputesUnaccountedAndBoundsSlowRing) {
	RequestTraceRecord trace{
	        .id = {.tenant_hash = "t1", .job_attempt = "job-a", .diagnosis_id = "diag-1", .revision = 1},
	        .total_start_mono_ns = 1000,
	        .total_end_mono_ns = 2000,
	};
	trace.spans.push_back(StageSpan{
	        .stage = RequestStage::queue,
	        .span_id = 1,
	        .start_mono_ns = 1000,
	        .end_mono_ns = 1300,
	});
	trace.spans.push_back(StageSpan{
	        .stage = RequestStage::read_scope,
	        .span_id = 2,
	        .parent_id = 1,
	        .start_mono_ns = 1300,
	        .end_mono_ns = 1700,
	        .logical_bytes = 1000,
	        .physical_read_bytes = 2500,
	        .sql_queries = 1,
	        .read_stats_known = true,
	});
	trace.spans.push_back(StageSpan{
	        .stage = RequestStage::decode,
	        .span_id = 3,
	        .parent_id = 1,
	        .start_mono_ns = 1500,
	        .end_mono_ns = 1800,
	});
	EXPECT_EQ(trace.covered_union_ns(), 800U);
	EXPECT_EQ(trace.unaccounted_ns(), 200U);
	EXPECT_DOUBLE_EQ(trace.read_amplification(), 2.5);

	RequestTraceRecord unknown_reads = trace;
	unknown_reads.spans[1].read_stats_known = false;
	EXPECT_LT(unknown_reads.read_amplification(), 0.0);

	BoundedSlowWindowRing ring(2, 500);
	ring.record(trace);
	auto second = trace;
	second.id.diagnosis_id = "diag-2";
	ring.record(second);
	auto third = trace;
	third.id.diagnosis_id = "diag-3";
	ring.record(third);

	const auto snapshot = ring.snapshot();
	ASSERT_EQ(snapshot.size(), 2U);
	EXPECT_EQ(snapshot[0].id.diagnosis_id, "diag-2");
	EXPECT_EQ(snapshot[1].id.diagnosis_id, "diag-3");
	EXPECT_EQ(ring.overflow_count(), 1U);
}

TEST(WorkerAdaptivePoller, AcceleratesBacklogBacksOffExponentiallyOnEmptyAndYieldsOnPressure) {
	AdaptivePoller poller({
	        .enabled = true,
	        .active_interval = 100ms,
	        .idle_cap = 2000ms,
	        .max_immediate_polls = 3,
	        .jitter_ppm = 0,
	});

	EXPECT_EQ(poller.next_delay({.found = 6, .confirmed = 4, .batch_limit = 8}), 0ms);
	EXPECT_EQ(poller.next_delay({.found = 6, .confirmed = 4, .batch_limit = 8}), 0ms);
	EXPECT_EQ(poller.next_delay({.found = 6, .confirmed = 4, .batch_limit = 8}), 0ms);
	EXPECT_EQ(poller.next_delay({.found = 6, .confirmed = 4, .batch_limit = 8}), 100ms);

	EXPECT_EQ(poller.next_delay({.found = 0, .confirmed = 0, .batch_limit = 8}), 200ms);
	EXPECT_EQ(poller.next_delay({.found = 0, .confirmed = 0, .batch_limit = 8}), 400ms);
	EXPECT_EQ(poller.next_delay({.found = 0, .confirmed = 0, .batch_limit = 8}), 800ms);
	EXPECT_EQ(poller.next_delay({.found = 0, .confirmed = 0, .batch_limit = 8}), 1600ms);
	EXPECT_EQ(poller.next_delay({.found = 0, .confirmed = 0, .batch_limit = 8}), 2000ms);

	EXPECT_EQ(poller.next_delay({.found = 2, .confirmed = 1, .batch_limit = 8}), 100ms);
	EXPECT_GE(poller.next_delay({.found = 4, .confirmed = 4, .batch_limit = 8, .backend_pressure = true}), 200ms);
}

TEST(WorkerFairDispatch, AppliesAgingToPreventStarvationAndChargesUnknownReadsConservatively) {
	CostScheduling cfg{
	        .enabled = true,
	        .capacity = 16,
	        .read_bytes_per_unit = 1024,
	        .cpu_us_per_unit = 10000,
	        .aging_credit_per_second = 5000,
	        .prioritize_first_revision = true,
	};
	WorkerBatch batch(1, cfg);

	Job heavy;
	heavy.id = "d-heavy-1";
	heavy.request.set_job_id("job-heavy");
	heavy.revision = 2;
	heavy.queued_ns = 0;

	std::vector<Job> round1{heavy};
	batch.run(std::stop_token{}, round1, [](Job& j, IncrementalSolver&) {
		j.window_reads->queries = 0;
		j.window_reads->missing = 1;
		return true;
	});
	EXPECT_EQ(batch.usage().missing_reads, 1U);

	Job heavy_next;
	heavy_next.id = "d-heavy-2";
	heavy_next.request.set_job_id("job-heavy");
	heavy_next.revision = 2;
	heavy_next.queued_ns = 0;

	Job aged_job;
	aged_job.id = "d-aged-1";
	aged_job.request.set_job_id("job-heavy-peer");
	aged_job.revision = 1;
	aged_job.queued_ns = 10LL * 1000000000LL;

	std::vector<std::string> execution_order;
	std::vector<Job> round2{heavy_next, aged_job};
	batch.run(std::stop_token{}, round2, [&](Job& j, IncrementalSolver&) {
		execution_order.push_back(j.id);
		j.window_reads->queries = 1;
		j.window_reads->bytes = 1024;
		return true;
	});
	ASSERT_EQ(execution_order.size(), 2U);
	EXPECT_EQ(execution_order[0], "d-aged-1");
	EXPECT_EQ(execution_order[1], "d-heavy-2");
}

TEST(InflightWindowCoalescer, CoalescesIdenticalReadsIsolatesCancellationAndTenantsAndCapsCacheBytes) {
	InflightWindowCoalescer coalescer(4096);
	WindowCacheKey key_t1{
	        .tenant = "tenant-a",
	        .auth_digest = "auth-1",
	        .route_epoch = 1,
	        .job_attempt = "train-1",
	        .begin_ns = 100,
	        .end_ns = 200,
	        .target_source = "rank-0",
	        .target_sequence = 7,
	        .cutoff_ns = 500,
	        .policy_digest = "pol-1",
	        .contract_revision = 1,
	        .max_events = 50000,
	        .max_bytes = 32ULL << 20,
	        .immutable_snapshot = true,
	};

	std::atomic<int> loader_calls{0};
	std::latch entered(1);
	std::latch release_loader(1);

	std::stop_source cancel_first;
	std::stop_source keep_second;

	auto loader = [&](std::stop_token token) {
		loader_calls.fetch_add(1);
		entered.count_down();
		release_loader.wait();
		if (token.stop_requested())
			throw Error("underlying read cancelled");
		v1::WindowInput w;
		w.set_tenant("tenant-a");
		w.set_job_id("train-1");
		return w;
	};

	auto f1 = std::async(std::launch::async,
	                     [&] { return coalescer.load(key_t1, cancel_first.get_token(), loader); });
	entered.wait();
	auto f2 =
	        std::async(std::launch::async, [&] { return coalescer.load(key_t1, keep_second.get_token(), loader); });
	std::this_thread::sleep_for(10ms);

	cancel_first.request_stop();
	EXPECT_THROW(f1.get(), Error);

	release_loader.count_down();
	const auto shared_res = f2.get();
	ASSERT_NE(shared_res, nullptr);
	EXPECT_EQ(shared_res->job_id(), "train-1");
	EXPECT_EQ(loader_calls.load(), 1);

	const auto cached_res = coalescer.load(key_t1, std::stop_token{}, loader);
	EXPECT_EQ(loader_calls.load(), 1);
	EXPECT_EQ(cached_res->job_id(), "train-1");

	auto key_t2 = key_t1;
	key_t2.tenant = "tenant-b";
	const auto t2_res = coalescer.load(key_t2, std::stop_token{}, [&](std::stop_token) {
		loader_calls.fetch_add(1);
		v1::WindowInput w;
		w.set_tenant("tenant-b");
		w.set_job_id("train-1");
		return w;
	});
	EXPECT_EQ(loader_calls.load(), 2);
	EXPECT_EQ(t2_res->tenant(), "tenant-b");

	{
		InflightWindowCoalescer transient(0);
		std::latch started_bg(1);
		std::stop_source cancel_sole;
		auto f_sole = std::async(std::launch::async, [&] {
			return transient.load(key_t1, cancel_sole.get_token(),
			                      [&](std::stop_token tok) -> v1::WindowInput {
				                      started_bg.count_down();
				                      while (!tok.stop_requested())
					                      std::this_thread::sleep_for(2ms);
				                      throw Error("stopped cleanly");
			                      });
		});
		started_bg.wait();
		cancel_sole.request_stop();
		EXPECT_THROW(f_sole.get(), Error);

		const auto fresh_after_cancel =
		        transient.load(key_t1, std::stop_token{}, [](std::stop_token) -> v1::WindowInput {
			        v1::WindowInput w;
			        w.set_tenant("tenant-a");
			        w.set_job_id("fresh-after-abandon");
			        return w;
		        });
		ASSERT_NE(fresh_after_cancel, nullptr);
		EXPECT_EQ(fresh_after_cancel->job_id(), "fresh-after-abandon");
	}
}

TEST(BoundedWindowStream, MatchesTwoPassPrecheckAtMinusOneEqualAndPlusOneWithDuplicates) {
	auto two_pass_oversized = [](const std::vector<std::string>& raw_rows, size_t max_events, size_t max_bytes) {
		const size_t scanned = std::min(raw_rows.size(), max_events + 1);
		size_t total_bytes = 0;
		for (size_t i = 0; i < scanned; ++i)
			total_bytes += raw_rows[i].size();
		return scanned > max_events || total_bytes > max_bytes;
	};

	auto single_pass = [](const std::vector<std::string>& raw_rows, size_t max_events, size_t max_bytes) {
		storage::BoundedWindowAccumulator acc(max_events, max_bytes);
		for (size_t i = 0; i < std::min(raw_rows.size(), max_events + 1); ++i) {
			if (!acc.offer_raw_row(raw_rows[i]))
				break;
		}
		return acc;
	};

	const std::vector<std::string> rows_4{"abcd", "abcd", "efgh", "ijkl"};
	for (size_t max_ev : {size_t{3}, size_t{4}, size_t{5}}) {
		const auto acc = single_pass(rows_4, max_ev, 100);
		EXPECT_EQ(acc.oversized(), two_pass_oversized(rows_4, max_ev, 100)) << "max_ev=" << max_ev;
	}
	for (size_t max_b : {size_t{15}, size_t{16}, size_t{17}}) {
		const auto acc = single_pass(rows_4, 10, max_b);
		EXPECT_EQ(acc.oversized(), two_pass_oversized(rows_4, 10, max_b)) << "max_b=" << max_b;
	}
	const auto valid_acc = single_pass(rows_4, 4, 16);
	EXPECT_FALSE(valid_acc.oversized());
	ASSERT_EQ(valid_acc.unique_rows().size(), 3U);
}

class CoalescedWorkerRepo final : public Repository {
public:
	std::stop_source stop;
	std::atomic<int> loads{0};
	mutable std::mutex mu;
	bool polled = false;
	std::map<std::string, v1::Diagnosis> published;
	std::map<std::string, Artifact> artifacts_by_id;

	std::vector<Job> pending(std::string_view, size_t) override {
		std::lock_guard lock(mu);
		if (polled) {
			stop.request_stop();
			return {};
		}
		polled = true;
		std::vector<Job> jobs(2);
		for (size_t i = 0; i < 2; ++i) {
			jobs[i].id = std::string(63, 'a') + static_cast<char>('1' + i);
			jobs[i].revision = 1;
			jobs[i].input_cutoff = 500;
			jobs[i].request.set_job_id("job-shared");
			jobs[i].request.set_begin_ns(10);
			jobs[i].request.set_end_ns(100);
			jobs[i].request.mutable_target()->set_source_instance("rank-0");
			jobs[i].request.mutable_target()->set_sequence(1);
		}
		return jobs;
	}

	v1::WindowInput load(std::string_view tenant, const Job& job, size_t, size_t) override {
		loads.fetch_add(1);
		std::this_thread::sleep_for(15ms);
		v1::WindowInput w;
		w.set_tenant(std::string(tenant));
		w.set_job_id(job.request.job_id());
		w.set_begin_ns(job.request.begin_ns());
		w.set_end_ns(job.request.end_ns());
		*w.mutable_target() = job.request.target();
		auto* ev = w.add_events();
		ev->set_job_id(w.job_id());
		ev->set_host_id("node-0");
		ev->set_provider("scheduler");
		ev->set_schema_version(1);
		*ev->mutable_id() = w.target();
		ev->mutable_stamp()->set_domain("monotonic");
		ev->mutable_stamp()->set_calibration_epoch(1);
		ev->mutable_stamp()->set_raw_ns(20);
		ev->mutable_stamp()->set_normalized_ns(20);
		ev->mutable_stamp()->set_uncertainty_ns(0);
		*ev->mutable_execution()->mutable_end() = ev->stamp();
		ev->mutable_execution()->mutable_end()->set_raw_ns(50);
		ev->mutable_execution()->mutable_end()->set_normalized_ns(50);
		ev->mutable_execution()->set_kind(v1::RESOURCE_SERVICE);
		ev->mutable_execution()->set_predecessors_complete(true);
		return w;
	}

	void save_artifact(std::string_view, std::string_view id, uint64_t, int64_t, ArtifactKind,
	                   const Artifact& item) override {
		std::lock_guard lock(mu);
		artifacts_by_id[std::string(id)] = item;
	}

	std::vector<Artifact> artifacts(std::string_view, std::string_view id, uint64_t, int64_t, ArtifactKind,
	                                size_t) override {
		std::lock_guard lock(mu);
		const auto it = artifacts_by_id.find(std::string(id));
		return it == artifacts_by_id.end() ? std::vector<Artifact>{} : std::vector<Artifact>{it->second};
	}

	std::optional<v1::Diagnosis> diagnosis(std::string_view, std::string_view id,
	                                       std::optional<uint64_t>) override {
		std::lock_guard lock(mu);
		const auto it = published.find(std::string(id));
		return it == published.end() ? std::nullopt : std::optional<v1::Diagnosis>(it->second);
	}

	void publish(std::string_view, const Job& job, const v1::Diagnosis& result, std::string_view) override {
		std::lock_guard lock(mu);
		published[job.id] = result;
	}

	void fail_job(std::string_view, const Job&, std::string_view, int64_t) override {}
	bool cancelled(std::string_view, std::string_view) override { return false; }
	bool cancel(std::string_view, std::string_view) override { return false; }
	void write_facts(std::string_view, const v1::FactBatch&) override {}
	v1::PlanAssignment probe_plan(std::string_view, const v1::PlanRequest&) override { return {}; }
	std::vector<Followup> followups(std::string_view, std::string_view, std::string_view) override { return {}; }
	void submit(std::string_view, std::string_view, const v1::DiagnosisRequest&) override {}
	std::vector<v1::Event> capabilities(std::string_view, std::string_view, std::string_view) override {
		return {};
	}
	int64_t snapshot_expiration(int64_t cutoff) const override { return cutoff + 3600'000'000'000LL; }
};

TEST(GraphWorkerRuntimeWiring, CoalescesConcurrentIdenticalWindowReadsAndRecordsMultiStageTraces) {
	(void)v1::WorkKind_Name(v1::RESOURCE_SERVICE);
	CoalescedWorkerRepo repo;
	LocalLeaseCoordinator leases;
	InflightWindowCoalescer coalescer(1ULL << 20, 2);
	BoundedSlowWindowRing ring(16, 0);

	WorkerOptions opts;
	opts.task_concurrency = 2;
	opts.batch_limit = 4;
	opts.read_coalescer = &coalescer;
	opts.slow_window_ring = &ring;

	run_worker(repo.stop.get_token(), repo, leases, "tenant-prod", 1ms, {}, opts, log::Logger::discard());

	EXPECT_EQ(repo.loads.load(), 1);
	{
		std::lock_guard lock(repo.mu);
		EXPECT_EQ(repo.published.size(), 2U);
	}
	const auto traces = ring.snapshot();
	ASSERT_EQ(traces.size(), 2U);
	for (const auto& tr : traces) {
		EXPECT_FALSE(tr.failed);
		EXPECT_GT(tr.id.fence, 0U);
		bool has_lease = false;
		bool has_read = false;
		bool has_solve = false;
		bool has_commit = false;
		bool has_publish = false;
		bool has_readback = false;
		for (const auto& sp : tr.spans) {
			has_lease |= (sp.stage == RequestStage::lease_wait);
			has_read |= (sp.stage == RequestStage::read_scope);
			has_solve |= (sp.stage == RequestStage::solve);
			has_commit |= (sp.stage == RequestStage::commit);
			has_publish |= (sp.stage == RequestStage::publish);
			has_readback |= (sp.stage == RequestStage::readback);
		}
		EXPECT_TRUE(has_lease);
		EXPECT_TRUE(has_read);
		EXPECT_TRUE(has_solve);
		EXPECT_TRUE(has_commit);
		EXPECT_TRUE(has_publish);
		EXPECT_TRUE(has_readback);
	}
}

TEST(WakeHintChannelTest, CoalescesRateLimitsPerTenantAndWakesWorkerWithoutSkippingPeriodicFallback) {
	WakeHintChannel hints(50ms, 16);
	EXPECT_FALSE(hints.notify(""));
	EXPECT_TRUE(hints.notify("tenant-a"));
	EXPECT_FALSE(hints.notify("tenant-a"));
	EXPECT_TRUE(hints.notify("tenant-b"));

	const auto t0 = std::chrono::steady_clock::now();
	EXPECT_TRUE(hints.wait_or_sleep(std::stop_token{}, "tenant-a", 2s));
	EXPECT_LT(std::chrono::steady_clock::now() - t0, 500ms);

	const auto t1 = std::chrono::steady_clock::now();
	EXPECT_FALSE(hints.wait_or_sleep(std::stop_token{}, "tenant-a", 15ms));
	EXPECT_GE(std::chrono::steady_clock::now() - t1, 10ms);
}

TEST(WorkerSlotPoolTest, RefillsFreeSlotWhileSlowJobRunsAndDeduplicatesInflightWindowGeneration) {
	WorkerSlotPool pool(2, CostScheduling{.enabled = true, .capacity = 16});
	std::latch slow_started(1);
	std::latch release_slow(1);
	std::atomic<int> fast_completed{0};
	std::atomic<int> slow_executions{0};

	auto make_job = [](const std::string& id, const std::string& job_name, uint64_t rev) {
		Job j;
		j.id = id;
		j.revision = rev;
		j.request.set_job_id(job_name);
		return j;
	};

	auto handler = [&](Job& j, IncrementalSolver&) -> bool {
		if (j.window_reads) {
			j.window_reads->queries = 1;
			j.window_reads->bytes = 1024;
		}
		if (j.id == "diag-slow") {
			slow_executions.fetch_add(1);
			slow_started.count_down();
			release_slow.wait();
			return true;
		}
		fast_completed.fetch_add(1);
		return true;
	};

	std::vector<Job> wave1{make_job("diag-slow", "job-s", 1), make_job("diag-fast-1", "job-f", 1)};
	EXPECT_EQ(pool.submit_available(wave1, handler), 2U);
	slow_started.wait();

	const auto deadline = std::chrono::steady_clock::now() + 2s;
	while (fast_completed.load() < 1 && std::chrono::steady_clock::now() < deadline) {
		std::this_thread::sleep_for(2ms);
	}
	ASSERT_EQ(fast_completed.load(), 1);

	std::vector<Job> wave2{make_job("diag-slow", "job-s", 1), make_job("diag-fast-2", "job-f", 1)};
	EXPECT_EQ(pool.submit_available(wave2, handler), 1U);

	while (fast_completed.load() < 2 && std::chrono::steady_clock::now() < deadline) {
		std::this_thread::sleep_for(2ms);
	}
	EXPECT_EQ(fast_completed.load(), 2);
	EXPECT_EQ(slow_executions.load(), 1);

	release_slow.count_down();
	pool.drain();
	EXPECT_EQ(pool.confirmed_total(), 3U);
}

TEST(GraphWorkerAppConfig, DecodesAndValidatesAdaptivePollCoalescerTraceRingSlotRefillAndAging) {
	const auto cfg = config::parse<app::graph_worker::Config>(R"(
tenant: prod-tenant
storage:
  driver: clickhouse
  options:
    addrs: ["127.0.0.1:9000"]
    causality_enabled: true
poll_interval: 2s
batch_limit: 8
task_concurrency: 2
slot_refill: true
read_coalesce_enabled: true
read_coalesce_max_bytes: 16777216
read_coalesce_max_inflight: 32
slow_window_ring_capacity: 64
slow_window_threshold_ns: 1400000000
adaptive_poll:
  enabled: true
  active_interval: 150ms
  idle_cap: 2s
  max_immediate_polls: 3
  jitter_ppm: 100000
cost_scheduling:
  enabled: true
  capacity: 16
  aging_credit_per_second: 2500
  prioritize_first_revision: true
)");
	cfg.validate();
	EXPECT_TRUE(cfg.slot_refill);
	EXPECT_TRUE(cfg.read_coalesce_enabled);
	EXPECT_EQ(cfg.read_coalesce_max_bytes, 16777216ULL);
	EXPECT_EQ(cfg.read_coalesce_max_inflight, 32U);
	EXPECT_EQ(cfg.slow_window_ring_capacity, 64U);
	EXPECT_TRUE(cfg.adaptive_poll.enabled);
	EXPECT_EQ(cfg.adaptive_poll.active_interval, 150ms);
	EXPECT_EQ(cfg.cost_scheduling.aging_credit_per_second, 2500ULL);
	EXPECT_TRUE(cfg.cost_scheduling.prioritize_first_revision);

	auto over_cap = cfg;
	over_cap.read_coalesce_max_bytes = 128ULL << 20;
	EXPECT_THROW(over_cap.validate(), Error);
}

}  // namespace
}  // namespace etrace::causality
