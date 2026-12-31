#include <gtest/gtest.h>

#include <cstdint>
#include <string>

#include "agent/processor/symbol_cache.h"
#include "agent/source/fact_pipeline.h"
#include "agent/source/offcpu/bpf/sampling_decision.h"

namespace etrace::agent {
namespace {

TEST(OffcpuSamplingDecision, PreservesRequiredObligationAcrossDetailSkipThrottleAndZeroRate) {
	__u64 slots[2]{};
	const __u64 now_ns = 1000000000ULL;

	const auto skip = offcpu_decide_sampling(1, 0, 0, 1, now_ns, 10, 10, &slots[0], &slots[1]);
	EXPECT_EQ(skip.required, 1U);
	EXPECT_EQ(skip.stack, 0U);
	EXPECT_EQ(skip.throttled, 0U);

	const auto admitted = offcpu_decide_sampling(1, 0, 1, 1, now_ns, 10, 10, &slots[0], &slots[1]);
	EXPECT_EQ(admitted.required, 1U);
	EXPECT_EQ(admitted.stack, 1U);
	EXPECT_EQ(admitted.throttled, 0U);

	const auto limited = offcpu_decide_sampling(1, 0, 1, 1, now_ns, 10, 10, &slots[0], &slots[1]);
	EXPECT_EQ(limited.required, 1U);
	EXPECT_EQ(limited.stack, 0U);
	EXPECT_EQ(limited.throttled, 1U);

	const auto trace_admitted = offcpu_decide_sampling(1, 1, 0, 1, now_ns, 10, 10, &slots[0], &slots[1]);
	EXPECT_EQ(trace_admitted.stack, 1U);
	const auto trace_limited = offcpu_decide_sampling(1, 1, 0, 1, now_ns, 10, 10, &slots[0], &slots[1]);
	EXPECT_EQ(trace_limited.required, 1U);
	EXPECT_EQ(trace_limited.stack, 0U);
	EXPECT_EQ(trace_limited.throttled, 1U);

	const auto replenished =
	        offcpu_decide_sampling(1, 0, 1, 1, now_ns + 100000000ULL, 10, 10, &slots[0], &slots[1]);
	EXPECT_EQ(replenished.stack, 1U);

	const auto unlimited = offcpu_decide_sampling(1, 0, 1, 1, now_ns, 0, 0, &slots[0], &slots[1]);
	EXPECT_EQ(unlimited.stack, 1U);

	const auto disabled = offcpu_decide_sampling(1, 1, 0, 0, now_ns, 0, 0, &slots[0], &slots[1]);
	EXPECT_EQ(disabled.required, 1U);
	EXPECT_EQ(disabled.stack, 0U);
	EXPECT_EQ(disabled.throttled, 0U);
}

TEST(OffcpuSamplingDecision, CheapTargetFilterRejectsIdleAndForeignTgidOnlyWhenScoped) {
	EXPECT_EQ(offcpu_cheap_target_possible(0, 0, 0), 0U);
	EXPECT_EQ(offcpu_cheap_target_possible(101, 100, 0), 1U);
	EXPECT_EQ(offcpu_cheap_target_possible(101, 100, 100), 1U);
	EXPECT_EQ(offcpu_cheap_target_possible(202, 200, 100), 0U);
}

TEST(BoundedSymbolCache, ValidatesBuildIdMappingGenerationAndProcessLifecycleScope) {
	symbolize::BoundedSymbolCache cache(4);
	const symbolize::ProcessSymbolScope scope_v1{
	        .pid = 4242,
	        .exec_generation = 1,
	        .mapping_generation = 7,
	        .redact_epoch = 1,
	};
	const symbolize::SymbolCacheKey key_a{
	        .build_id = "build-abc",
	        .mapping_generation = 7,
	        .module_offset = 0x1234,
	        .options_flags = 0,
	};
	cache.put(scope_v1, key_a, symbol::Resolved{.function = "ncclAllReduce", .module = "libnccl.so.2"});

	const auto hit = cache.lookup(scope_v1, key_a);
	ASSERT_TRUE(hit.has_value());
	EXPECT_EQ(hit->function, "ncclAllReduce");

	auto exec_changed = scope_v1;
	exec_changed.exec_generation = 2;
	EXPECT_FALSE(cache.lookup(exec_changed, key_a).has_value());
	EXPECT_FALSE(cache.lookup(scope_v1, key_a).has_value());

	cache.put(exec_changed, key_a, symbol::Resolved{.function = "worker_main", .module = "python3"});
	auto redact_changed = exec_changed;
	redact_changed.redact_epoch = 2;
	EXPECT_FALSE(cache.lookup(redact_changed, key_a).has_value());
}

causality::v1::Event make_numbered_fact(std::string source, uint64_t seq, int64_t ts_ns) {
	causality::v1::Event e;
	e.set_schema_version(1);
	e.set_host_id("node-0");
	e.set_job_id("job-1");
	e.set_provider("etrace-linux");
	e.mutable_id()->set_source_instance(std::move(source));
	e.mutable_id()->set_sequence(seq);
	e.mutable_stamp()->set_domain("monotonic");
	e.mutable_stamp()->set_calibration_epoch(1);
	e.mutable_stamp()->set_raw_ns(ts_ns);
	e.mutable_stamp()->set_normalized_ns(ts_ns);
	e.mutable_stamp()->set_uncertainty_ns(0);
	e.mutable_observation()->set_kind(causality::v1::ObservedInterval::OFF_CPU_BLOCKED);
	*e.mutable_observation()->mutable_end() = e.stamp();
	e.mutable_observation()->mutable_end()->set_raw_ns(ts_ns + 1000);
	e.mutable_observation()->mutable_end()->set_normalized_ns(ts_ns + 1000);
	return e;
}

TEST(FactPipelineEpochLedger, AuditsCompleteEpochPreSequenceDropsAndUnclosedTailAborts) {
	FactPipeline clean({.host_id = "node-0", .job_id = "job-1", .reorder_window_ns = 0});
	ASSERT_TRUE(clean.emit(make_numbered_fact("linux-sched", 1, 1000)).ok());
	ASSERT_TRUE(clean.emit(make_numbered_fact("linux-sched", 2, 2000)).ok());
	const auto clean_audit = clean.finalize_source_epoch("linux-sched");
	EXPECT_EQ(clean_audit.status, causality::LedgerStatus::complete);
	EXPECT_EQ(clean_audit.contiguous_watermark, 2U);

	FactPipeline pre_loss({.host_id = "node-0", .job_id = "job-1", .reorder_window_ns = 0});
	ASSERT_TRUE(pre_loss.emit(make_numbered_fact("linux-sched", 1, 1000)).ok());
	pre_loss.record_pre_sequence_loss("linux-sched", "decoder_rate_budget", 4, {1500, 1900});
	ASSERT_TRUE(pre_loss.emit(make_numbered_fact("linux-sched", 2, 2000)).ok());
	const auto pre_audit = pre_loss.finalize_source_epoch("linux-sched");
	EXPECT_EQ(pre_audit.status, causality::LedgerStatus::partial);
	EXPECT_EQ(pre_audit.pre_sequence_unknown, 4U);
	EXPECT_TRUE(pre_audit.missing_ranges.empty());

	FactPipeline tail_loss({.host_id = "node-0", .job_id = "job-1", .reorder_window_ns = 0});
	ASSERT_TRUE(tail_loss.emit(make_numbered_fact("offcpu", 1, 1000)).ok());
	tail_loss.record_tail_unclosed("offcpu", "observe_emit_rejected", 6, {2000, 5000});
	const auto tail_audit = tail_loss.finalize_source_epoch("offcpu");
	EXPECT_EQ(tail_audit.status, causality::LedgerStatus::partial);
	EXPECT_TRUE(tail_audit.unclosed_tail);
	EXPECT_EQ(tail_audit.tail_untried, 6U);

	tail_loss.record_pre_sequence_loss("linux-sched", "decoder_budget", 2, {1000, 1200});
	ASSERT_TRUE(tail_loss.flush(std::stop_token{}).ok());
	const auto drained = tail_loss.drain_batches(999999);
	std::set<uint64_t> delivery_seqs;
	for (const auto& batch : drained) {
		for (const auto& ev : batch.events()) {
			if (ev.has_gap() && ev.id().source_instance() == "delivery") {
				EXPECT_TRUE(delivery_seqs.insert(ev.id().sequence()).second);
			}
		}
	}
	EXPECT_EQ(delivery_seqs.size(), 2U);
}

}  // namespace
}  // namespace etrace::agent
