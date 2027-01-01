#include <gtest/gtest.h>

#include "causality/v1/diagnosis.pb.h"
#include "query/evidence_health.h"

namespace etrace::query {
namespace {
namespace v1 = causality::v1;

TEST(EvidenceHealth, ContradictedNcclCompletionExplainsClockConflict) {
	v1::Diagnosis report;
	report.set_status("PARTIAL");
	for (const auto* reason : {"clock_order_conflict", "incomplete_collective", "nccl_proxy_early_completion"})
		report.add_unknown_reasons(reason);
	const auto health = diagnosis_health(report);
	EXPECT_EQ(health.state, "COLLECTIVE_INCOMPLETE");
	EXPECT_NE(health.summary.find("NCCL"), std::string_view::npos);
	EXPECT_NE(health.action.find("CUPTI"), std::string_view::npos);
	report.set_truncated(true);
	EXPECT_EQ(diagnosis_health(report).state, "TRUNCATED");
}

TEST(EvidenceHealth, FreshnessUsesFullIntervalAndSeparatesInactiveSources) {
	constexpr int64_t now = 100'000'000'000;
	v1::Event event;
	auto* stamp = event.mutable_stamp();
	stamp->set_calibration_epoch(1);
	stamp->set_normalized_ns(now - 15'000'000'000);
	stamp->set_uncertainty_ns(10);
	auto* caps = event.mutable_capabilities();
	auto* telemetry = caps->mutable_telemetry();
	telemetry->set_clock_source("ptp");
	telemetry->set_clock_synced(true);
	EXPECT_EQ(heartbeat_health(event, now).state, "AGE_UNCERTAIN");
	stamp->set_normalized_ns(now + 11);
	EXPECT_EQ(heartbeat_health(event, now).state, "CLOCK_UNKNOWN");
	stamp->set_normalized_ns(now - 100);
	EXPECT_EQ(heartbeat_health(event, now).state, "OBSERVED");
	caps->add_sources()->set_name("sched_detail");
	EXPECT_EQ(heartbeat_health(event, now).state, "NO_ACTIVE_SOURCE");
	caps->mutable_sources(0)->set_active(true);
	telemetry->set_clock_source("configured");
	telemetry->set_clock_synced(false);
	EXPECT_EQ(heartbeat_health(event, now).state, "CONFIGURED_CLOCK");
	stamp->clear_uncertainty_ns();
	EXPECT_EQ(heartbeat_health(event, now).state, "CLOCK_UNKNOWN");
}

TEST(EvidenceHealth, ZeroDelayNeedsPositiveReferenceAndCompleteEvidence) {
	v1::Diagnosis report;
	report.set_status("COMPLETE");
	EXPECT_EQ(diagnosis_health(report).state, "COMPLETE");
	report.set_critical_path_delay_ns(0);
	report.set_reference_baseline_ns(0);
	report.set_reference_model("calibrated");
	EXPECT_EQ(diagnosis_health(report).state, "COMPLETE");
	report.set_reference_baseline_ns(200);
	EXPECT_EQ(diagnosis_health(report).state, "NO_EXCESS_DELAY");
	report.mutable_coverage()->set_sources_with_gaps(1);
	EXPECT_EQ(diagnosis_health(report).state, "INCOMPLETE");
	report.set_truncated(true);
	EXPECT_EQ(diagnosis_health(report).state, "TRUNCATED");
	report.set_status("CANCELLED");
	EXPECT_EQ(diagnosis_health(report).state, "CANCELLED");
}

TEST(EvidenceHealth, DistinguishesMissingFactsAndRecoveryActions) {
	const std::pair<const char*, const char*> cases[] = {{"unverified_resource_lifetime", "LIFETIME_UNKNOWN"},
	                                                     {"unverified_device_prefix", "DEVICE_COVERAGE"},
	                                                     {"incomplete_collective", "COLLECTIVE_INCOMPLETE"},
	                                                     {"incomplete_wait_predicate", "WAIT_UNRESOLVED"},
	                                                     {"clock_order_conflict", "CLOCK_UNKNOWN"},
	                                                     {"target_not_observed", "TARGET_MISSING"},
	                                                     {"missing_unknown_provider", "INCOMPLETE"}};
	for (const auto& [reason, state] : cases) {
		v1::Diagnosis report;
		report.set_status("PARTIAL");
		report.add_unknown_reasons(reason);
		const auto health = diagnosis_health(report);
		EXPECT_EQ(health.state, state) << reason;
		EXPECT_FALSE(health.action.empty());
	}
	v1::Diagnosis retry;
	retry.set_status("RETRYING");
	retry.add_unknown_reasons("diagnosis_timeout");
	EXPECT_EQ(diagnosis_health(retry).state, "RETRYING");
	retry.set_status("FAILED");
	EXPECT_EQ(diagnosis_health(retry).state, "TIMED_OUT");
}
}  // namespace
}  // namespace etrace::query
