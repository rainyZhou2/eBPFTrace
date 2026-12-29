#include <gtest/gtest.h>

#include "agent/source/fact_pipeline.h"
#include "graph_worker/evidence_metrics.h"

namespace etrace::causality {
namespace {
TEST(EvidenceMetrics, CountsRanksOnceAcrossPhasesAndSeparatesNamespaces) {
	telemetry::Registry registry(false);
	EvidenceMetrics evidence(registry);
	v1::WindowInput input;
	v1::Diagnosis report;
	auto& group = *report.add_collectives();
	group.set_group_uuid("group");
	group.set_membership_epoch(1);
	group.set_sequence_namespace("dp");
	group.set_sequence(3);
	for (uint32_t i = 0; i < 24; ++i) {
		auto& event = *input.add_events();
		event.mutable_id()->set_source_instance("host");
		event.mutable_id()->set_sequence(i + 1);
		auto& c = *event.mutable_collective();
		c.set_group_uuid(group.group_uuid());
		c.set_membership_epoch(group.membership_epoch());
		c.set_sequence_namespace(group.sequence_namespace());
		c.set_sequence(group.sequence());
		c.set_rank(i % 8);
		c.set_phase(i < 8 ? v1::HOST_ARRIVAL : i < 16 ? v1::DEVICE_READY : v1::DEVICE_COMPLETE);
		c.mutable_operation()->set_name("All_Reduce");
		auto& item = *group.add_phases();
		*item.mutable_evidence() = event.id();
		item.set_rank(c.rank());
		item.set_phase(c.phase());
	}
	auto other = input.events(0);
	other.mutable_id()->set_source_instance("other");
	other.mutable_collective()->set_sequence_namespace("pp");
	other.mutable_collective()->mutable_operation()->set_name("broadcast");
	*input.add_events() = other;
	group.add_aggregate_ids("gate");
	evidence.observe(report, input);
	auto& closure = registry.counter_family("etrace_collective_closure_total");
	EXPECT_EQ(closure.Add({{"operation", "allreduce"}, {"size_bucket", "small"}, {"state", "closed"}}).Value(), 1);
	EXPECT_EQ(closure.Add({{"operation", "broadcast"}, {"size_bucket", "medium"}, {"state", "closed"}}).Value(), 0);
	group.clear_aggregate_ids();
	group.add_missing_ranks(8);
	evidence.observe(report, input);
	EXPECT_EQ(closure.Add({{"operation", "allreduce"}, {"size_bucket", "small"}, {"state", "partial"}}).Value(), 1);
}

TEST(EvidenceMetrics, SeparatesActivityClassFromDeviceType) {
	telemetry::Registry registry(false);
	EvidenceMetrics evidence(registry);
	v1::Diagnosis report;
	auto& assessment = *report.add_coverage_assessments();
	assessment.mutable_scope()->set_kind("gpu_partition");
	assessment.set_state("VERIFIED");
	evidence.observe(report, {});
	auto& coverage = registry.counter_family("etrace_coverage_windows_total");
	for (const auto* kind : {"compute", "copy", "communication"})
		EXPECT_EQ(coverage.Add({{"activity_class", kind}, {"state", "VERIFIED"}}).Value(), 1);
}
TEST(EvidenceMetrics, UnknownCommunicationProgressDoesNotDowngradeVerifiedActivity) {
	telemetry::Registry registry(false);
	EvidenceMetrics evidence(registry);
	v1::Diagnosis report;
	auto& assessment = *report.add_coverage_assessments();
	assessment.mutable_scope()->set_kind("gpu");
	assessment.set_state("PARTIAL");
	assessment.add_reason_codes("communication_progress_unknown");
	assessment.add_evidence_refs()->set_sequence(1);
	assessment.add_evidence_refs()->set_sequence(2);
	evidence.observe(report, {});
	auto& coverage = registry.counter_family("etrace_coverage_windows_total");
	EXPECT_EQ(coverage.Add({{"activity_class", "communication"}, {"state", "PARTIAL"}}).Value(), 1);
	EXPECT_EQ(coverage.Add({{"activity_class", "compute"}, {"state", "VERIFIED"}}).Value(), 1);
	assessment.add_reason_codes("incomplete_device_window");
	evidence.observe(report, {});
	EXPECT_EQ(coverage.Add({{"activity_class", "compute"}, {"state", "PARTIAL"}}).Value(), 1);
}

TEST(EvidenceMetrics, ClassProofAndObservedSourceWindowsRemainSeparate) {
	telemetry::Registry registry(false);
	EvidenceMetrics evidence(registry);
	v1::Diagnosis report;
	auto& assessment = *report.add_coverage_assessments();
	assessment.mutable_scope()->set_kind("gpu");
	assessment.add_verified_classes("copy");
	assessment.set_state("PARTIAL");
	v1::WindowInput input;
	input.set_job_id("job");
	input.set_end_ns(100);
	auto stamp = [](v1::ClockStamp* clock, int ns) {
		clock->set_domain("unix");
		clock->set_raw_ns(ns);
		clock->set_normalized_ns(ns);
		clock->set_calibration_epoch(1);
		clock->set_uncertainty_ns(0);
	};
	auto event = [&](const char* provider, int sequence, int at) -> v1::Event& {
		auto& e = *input.add_events();
		e.set_schema_version(1);
		e.set_contract_revision(1);
		e.set_job_id("job");
		e.set_host_id("host");
		e.set_provider(provider);
		e.mutable_id()->set_source_instance(provider);
		e.mutable_id()->set_sequence(sequence);
		stamp(e.mutable_stamp(), at);
		return e;
	};
	for (int i : {1, 2}) {
		auto& e = event("etrace-linux", i, 10 * i);
		auto* actor = e.mutable_actor();
		actor->set_kind("thread");
		actor->set_scope("host");
		actor->set_opaque_id("1:1");
		actor->set_generation(1);
		e.mutable_execution()->set_kind(v1::CPU_EXECUTION);
		stamp(e.mutable_execution()->mutable_end(), 10 * i + 20);
	}
	auto* io = event("etrace-storage", 1, 25).mutable_storage_io();
	io->set_phase(v1::StorageIO::DEVICE_SERVICE);
	io->set_request_id("request");
	io->set_attempt(1);
	stamp(io->mutable_end(), 36);
	evidence.observe(report, input);
	auto& coverage = registry.counter_family("etrace_coverage_windows_total");
	EXPECT_EQ(coverage.Add({{"activity_class", "compute"}, {"state", "PARTIAL"}}).Value(), 1);
	EXPECT_EQ(coverage.Add({{"activity_class", "copy"}, {"state", "VERIFIED"}}).Value(), 1);
	for (const auto* kind : {"cpu_scheduler", "storage_request"})
		EXPECT_EQ(coverage.Add({{"activity_class", kind}, {"state", "PARTIAL"}}).Value(), 1);
	auto& seconds = registry.counter_family("etrace_coverage_observed_seconds_total");
	EXPECT_DOUBLE_EQ(seconds.Add({{"activity_class", "cpu_scheduler"}}).Value(), 30e-9);
	EXPECT_DOUBLE_EQ(seconds.Add({{"activity_class", "storage_request"}}).Value(), 11e-9);
	stamp(io->mutable_end(), 20);
	evidence.observe(report, input);
	EXPECT_EQ(coverage.Add({{"activity_class", "storage_request"}, {"state", "CONFLICT"}}).Value(), 1);
}

TEST(EvidenceMetrics, SourceSealsNeedIndependentPersistenceAndExactProvenance) {
	auto stamp = [](v1::ClockStamp* c, uint64_t at) {
		c->set_domain("unix");
		c->set_calibration_epoch(1);
		c->set_raw_ns(at);
		c->set_normalized_ns(at);
		c->set_uncertainty_ns(0);
	};
	for (bool cpu : {true, false}) {
		const auto source = cpu ? "session-sched_base" : "storage";
		const auto kind = cpu ? "cpu_scheduler" : "storage_request";
		auto event = [&](const char* provider, const char* id, int sequence, uint64_t at) {
			v1::Event e;
			e.set_schema_version(1);
			e.set_contract_revision(1);
			e.set_provider(provider);
			e.set_host_id("host");
			e.set_job_id("job");
			e.mutable_id()->set_source_instance(id);
			e.mutable_id()->set_sequence(sequence);
			stamp(e.mutable_stamp(), at);
			return e;
		};
		auto data = event(cpu ? "etrace-linux" : "etrace-storage", source, 1, 20);
		auto seal = event("etrace-device-coverage", "auditor", 1, 10);
		auto& m = *seal.mutable_coverage_manifest();
		m.set_source(source);
		m.set_epoch(1);
		m.add_classes(kind);
		m.set_first_seq(1);
		m.set_exclusive(true);
		m.mutable_scope()->set_kind(kind);
		m.mutable_scope()->set_scope("host");
		m.mutable_scope()->set_opaque_id(source);
		m.mutable_scope()->set_generation(1);
		*seal.add_resources() = m.scope();
		m.set_close_kind(v1::CoverageManifest::OPEN);
		auto close = seal;
		stamp(close.mutable_stamp(), 40);
		close.mutable_id()->set_sequence(2);
		auto& tail = *close.mutable_coverage_manifest();
		tail.set_close_kind(v1::CoverageManifest::NATURAL_COMPLETION);
		stamp(tail.mutable_watermark(), 35);
		tail.set_last_seq(1);
		tail.set_event_count(1);
		tail.set_agent_received(100);
		tail.set_agent_persisted(100);
		tail.set_digest(cpu ? "8885f7d02b79ea58f02265c9c2f3cbbb6c5f5d7f481bc19f8adb1d6bf00612ab"
		                    : "30401f96938ff9104ed9154f80c863420ef627dbcc938176f2060c4fd9ba3a40");
		if (cpu) {
			data.set_probe_source("sched_base");
			data.mutable_actor()->set_opaque_id("1:1");
			data.mutable_actor()->set_kind("thread");
			data.mutable_actor()->set_generation(1);
			data.mutable_actor()->set_scope("host");
			data.mutable_execution()->set_kind(v1::CPU_EXECUTION);
			stamp(data.mutable_execution()->mutable_end(), 30);
		} else {
			auto& process = *data.mutable_execution_scope();
			process.set_host_tgid(1);
			process.set_namespace_tgid(1);
			process.set_host_boot_id("boot");
			process.set_pid_namespace(1);
			process.mutable_process()->set_kind("process");
			process.mutable_process()->set_scope("host");
			process.mutable_process()->set_opaque_id("boot:1");
			process.mutable_process()->set_generation(1);
			auto& io = *data.mutable_storage_io();
			io.set_phase(v1::StorageIO::DEVICE_SERVICE);
			io.set_request_id("req");
			io.set_attempt(1);
			stamp(io.mutable_end(), 30);
		}
		agent::FactPipeline pipeline({.host_id = "host", .job_id = "job"});
		ASSERT_TRUE(pipeline.emit(seal).ok());
		ASSERT_TRUE(pipeline.emit(data).ok());
		ASSERT_TRUE(pipeline.emit(close).ok());
		ASSERT_TRUE(pipeline.flush({}).ok());
		v1::WindowInput input;
		input.set_begin_ns(1);
		input.set_end_ns(50);
		input.set_job_id("job");
		for (auto& batch : pipeline.drain_batches(60)) {
			pipeline.update_persisted_counts(batch);
			pipeline.persisted(batch);
			for (const auto& e : batch.events())
				*input.add_events() = e;
		}
		ASSERT_EQ(input.events_size(), 3);
		auto& end = *input.mutable_events(2)->mutable_coverage_manifest();
		EXPECT_EQ(end.agent_received(), 1u);
		EXPECT_EQ(end.agent_persisted(), 1u);
		auto verified = [&] {
			telemetry::Registry registry(false);
			EvidenceMetrics evidence(registry);
			evidence.observe({}, input);
			return registry.counter_family("etrace_coverage_windows_total")
			        .Add({{"activity_class", kind}, {"state", "VERIFIED"}})
			        .Value();
		};
		EXPECT_EQ(verified(), 1);
		*input.add_events() = data;
		EXPECT_EQ(verified(), 1);
		stamp(input.mutable_events(3)->mutable_stamp(), 21);
		EXPECT_EQ(verified(), 0);
		input.mutable_events()->RemoveLast();
		end.clear_agent_persisted();
		EXPECT_EQ(verified(), 0);
		end.set_agent_persisted(1);
		end.set_digest(std::string(64, 'a'));
		EXPECT_EQ(verified(), 0);
		end.set_digest(tail.digest());
		end.set_epoch(2);
		EXPECT_EQ(verified(), 0);
		end.set_epoch(1);
		input.set_truncated(true);
		EXPECT_EQ(verified(), 0);
		input.set_truncated(false);
		auto gap = event("etrace-agent", "gaps", 1, 32);
		gap.mutable_gap()->set_affected_source(source);
		*input.add_events() = gap;
		EXPECT_EQ(verified(), 0);
	}
}

TEST(EvidenceMetrics, BoundsLabelsAndRecordsEachRequiredProviderOnce) {
	telemetry::Registry registry(false);
	EvidenceMetrics evidence(registry);
	v1::Diagnosis report;
	auto& gap = *report.add_evidence_gaps();
	gap.set_code("missing_device_clock");
	for (const auto* name : {"etrace-cupti", "etrace-linux", "etrace-cupti", "private-name"})
		gap.add_required_providers(name);
	report.add_coverage_assessments()->set_state("private-name");
	evidence.observe(report, {});
	auto& gaps = registry.counter_family("etrace_evidence_gaps_total");
	for (const auto* provider : {"cupti", "linux", "other"})
		EXPECT_EQ(gaps.Add({{"provider", provider}, {"reason", "missing"}}).Value(), 1);
	EXPECT_EQ(registry.text().find("private-name"), std::string::npos);
}
}  // namespace
}  // namespace etrace::causality
