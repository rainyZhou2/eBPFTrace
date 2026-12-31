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

#include "graph_worker/adaptive_poll.h"
#include "graph_worker/batch.h"
#include "graph_worker/read_coalescer.h"
#include "graph_worker/request_trace.h"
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

}  // namespace
}  // namespace etrace::causality
