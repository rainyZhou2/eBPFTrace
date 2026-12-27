#include <gtest/gtest.h>
#include <map>

#include "agent/source/fact_pipeline.h"
#include "causality/engine.h"
#include "core/causality/facts.h"

namespace etrace::causality {
namespace {
v1::ClockStamp at(uint64_t t) {
	v1::ClockStamp s;
	s.set_domain("unix");
	s.set_calibration_epoch(1);
	s.set_normalized_ns(t);
	s.set_uncertainty_ns(0);
	s.set_raw_ns(t);
	return s;
}

v1::Event event(std::string provider, int seq, int t) {
	v1::Event e;
	e.set_schema_version(1);
	e.set_contract_revision(1);
	e.set_job_id("job");
	e.set_host_id("host");
	e.set_provider(provider);
	e.mutable_id()->set_source_instance(provider);
	e.mutable_id()->set_sequence(seq);
	*e.mutable_stamp() = at(t);
	return e;
}

TEST(ExtendedEvidence, PayloadTagsAndPhaseValidationAreStable) {
	for (auto [field, tag] : {std::pair{"device_stall", 31},
	                          {"coverage_manifest", 32},
	                          {"group_membership", 33},
	                          {"storage_io", 34},
	                          {"workload_phase", 35},
	                          {"transfer_segment", 36},
	                          {"batch_membership", 37}}) {
		auto* descriptor = v1::Event::descriptor()->FindFieldByName(field);
		ASSERT_NE(descriptor, nullptr) << field;
		EXPECT_EQ(descriptor->number(), tag);
	}
	auto e = event("etrace-pytorch", 1, 2);
	for (int phase = 0; phase <= 6; ++phase) {
		e.mutable_collective()->set_phase(static_cast<v1::Phase>(phase));
		EXPECT_EQ(valid(e), phase >= 1 && phase <= 5);
	}
	e.set_contract_revision(2);
	e.mutable_collective()->set_phase(v1::DEVICE_READY);
	EXPECT_FALSE(valid(e));
}

TEST(ExtendedEvidence, LegacyFactsStayDeliverableWhenAnExtensionIsUnsupported) {
	agent::FactPipeline pipeline({.host_id = "host", .job_id = "job", .reorder_window_ns = 0});
	for (int i = 1; i <= 20; ++i) {
		auto e = event("source", i, i);
		e.set_contract_revision(i % 2);
		e.mutable_execution()->set_kind(v1::RESOURCE_SERVICE);
		*e.mutable_execution()->mutable_end() = at(i + 1);
		ASSERT_TRUE(pipeline.emit(std::move(e)).ok());
	}
	auto batches = pipeline.drain_batches(100);
	ASSERT_EQ(batches.size(), 2u);
	for (const auto& batch : batches) {
		ASSERT_EQ(batch.events_size(), 10);
		for (const auto& e : batch.events())
			EXPECT_EQ(e.contract_revision(), batch.events(0).contract_revision());
	}
}

TEST(ExtendedEvidence, BatchSurvivesAgentNormalizationAndSerialization) {
	agent::FactPipeline pipeline({.host_id = "host", .job_id = "job", .reorder_window_ns = 0});
	auto e = event("etrace-workload", 1, 20);
	auto* b = e.mutable_batch_membership();
	b->set_run_key("run");
	b->set_batch_id("batch");
	b->set_engine_epoch(1);
	b->set_batch_generation(2);
	b->set_phase("PREFILL");
	b->set_engine_version("v1");
	b->set_result(v1::SATISFIED);
	*b->mutable_end() = at(50);
	auto* m = b->add_members();
	m->set_attempt(1);
	m->set_unit_key("req");
	ASSERT_TRUE(pipeline.emit(e).ok());
	auto batches = pipeline.drain_batches(1000);
	ASSERT_EQ(batches.size(), 1u);
	v1::FactBatch decoded;
	ASSERT_TRUE(decoded.ParseFromString(batches.front().SerializeAsString()));
	ASSERT_EQ(decoded.events_size(), 1);
	EXPECT_EQ(decoded.events(0).SerializeAsString(), e.SerializeAsString());
	*b->add_members() = *m;
	EXPECT_FALSE(pipeline.emit(e).ok());
}
}  // namespace
}  // namespace etrace::causality
