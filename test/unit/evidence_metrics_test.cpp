#include <gtest/gtest.h>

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
