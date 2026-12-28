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
