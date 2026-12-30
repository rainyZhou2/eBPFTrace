#include <gtest/gtest.h>

#include "agent/exporter/grpc.h"
#include "agent/fact_runtime.h"
#include "agent/policy/capture.h"
#include "agent/source/fact_pipeline.h"
#include "agent/source/time_sync.h"
#include "analysis/probe_plan.h"
#include "collector/causality/capture.h"
#include "collector/grpc.h"
#include "platform/grpc.h"
#include "testutil.h"

namespace etrace {
namespace {
namespace v1 = causality::v1;
constexpr int64_t base = 1700000000000000000;
v1::Event wait_event(int64_t t = base, uint64_t sequence = 1) {
	v1::Event e;
	e.set_job_id("train");
	e.set_host_id("node");
	e.set_provider("etrace-linux");
	e.set_schema_version(1);
	e.mutable_id()->set_source_instance("sched");
	e.mutable_id()->set_sequence(sequence);
	auto* stamp = e.mutable_stamp();
	stamp->set_domain("unix");
	stamp->set_normalized_ns(t);
	stamp->set_raw_ns(t);
	stamp->set_calibration_epoch(1);
	stamp->set_uncertainty_ns(100);
	*e.mutable_wait()->mutable_end() = *stamp;
	e.mutable_wait()->mutable_end()->set_raw_ns(t + 1000);
	e.mutable_wait()->mutable_end()->set_normalized_ns(t + 1000);
	return e;
}
v1::Event classified_wait(int64_t time, uint64_t sequence = 1) {
	auto event = wait_event(time, sequence);
	event.set_workload_cohort(std::string(64, 'b'));
	return event;
}

TEST(Capture, PendingRequestsAndBatchCountsAloneCannotFormACohort) {
	agent::policy::HistoryRing history(8);
	agent::policy::Capture session(0, 999, false, {}, "inference");
	v1::FactBatch batch;
	for (unsigned i = 1; i <= 100; ++i) {
		auto& event = *batch.add_events();
		event = wait_event(base, i);
		event.set_trace_id(std::string(16, static_cast<char>(i)));
		auto& membership = *batch.add_events()->mutable_batch_membership();
		*membership.mutable_boundary_ref() = event.id();
		membership.add_members()->set_unit_key("r");
	}
	EXPECT_FALSE(session.detect(batch, history, base + 2000));
	EXPECT_TRUE(batch.events(0).workload_cohort().empty());
	auto& phase = *batch.add_events()->mutable_workload_phase();
	*phase.mutable_boundary_ref() = batch.events(0).id();
	phase.set_input_tokens(56);
	EXPECT_FALSE(session.detect(batch, history, base + 2500));
	EXPECT_EQ(batch.events(0).workload_cohort().size(), 64u);
	EXPECT_TRUE(batch.events(2).workload_cohort().empty());
}

TEST(Capture, PartialSamplesAndUnknownFollowupDoNotMatchByFamilyAlone) {
	agent::policy::Capture session(0, 999, true);
	agent::policy::HistoryRing history(8);
	v1::FactBatch batch;
	for (unsigned i = 1; i <= 99; ++i)
		*batch.add_events() = classified_wait(base, i);
	*batch.add_events() = wait_event(base, 100);
	EXPECT_FALSE(session.detect(batch, history, base + 2000));
	*batch.mutable_events(99) = classified_wait(base, 100);
	EXPECT_TRUE(session.detect(batch, history, base + 2000));
	v1::WindowInput input;
	*input.mutable_events() = batch.events();
	ASSERT_TRUE(collector::verify_samples(input, batch.trigger(), batch.events(99)));
	for (auto& event : *input.mutable_events())
		event.clear_workload_cohort();
	batch.mutable_trigger()->set_comparison(causality::comparison_key(input.events(99)));
	EXPECT_FALSE(collector::verify_samples(input, batch.trigger(), input.events(99)));
	v1::PlanAssignment grant;
	grant.set_plan_id("capture");
	grant.set_diagnosis_id("parent");
	grant.set_revision(1);
	grant.set_expires_ns(base + 4000);
	grant.mutable_plan()->set_comparison(causality::comparison_key(input.events(99)));
	session.arm(grant, base, history);
	batch.Clear();
	*batch.add_events() = input.events(99);
	EXPECT_FALSE(session.detect(batch, history, base + 3000));
}

TEST(Capture, ProbeAccountingAndFeedbackExcludeBaselineAndUnrelatedEdges) {
	agent::policy::ProbeAccounting meter;
	v1::PlanAssignment grant;
	grant.set_plan_id(std::string(64, 'a'));
	grant.mutable_plan()->add_sources("block_io");
	v1::CapabilitySnapshot inventory;
	auto& source = *inventory.add_sources();
	source.set_name("block_io");
	source.set_version("core/2");
	source.set_active(true);
	source.add_resolves("missing_block_service");
	meter.start(grant, inventory);
	auto target = wait_event();
	auto proof = wait_event(base, 2);
	proof.set_probe_source("block_io");
	target.set_probe_source("sched_base");
	meter.bind(target);
	meter.bind(proof);
	EXPECT_TRUE(target.capture_ref().empty());
	EXPECT_EQ(proof.capture_ref(), grant.plan_id());
	v1::FactBatch batch;
	*batch.add_events() = target;
	*batch.add_events() = proof;
	meter.record(batch, agent::policy::Delivery::persisted);
	meter.record(batch, agent::policy::Delivery::exported);
	auto counts = meter.finish(grant.plan_id());
	EXPECT_EQ(counts.events, 1u);
	EXPECT_EQ(counts.bytes, proof.ByteSizeLong());
	v1::DiagnosisRequest command;
	command.set_capture_ref(grant.plan_id());
	auto* trial = command.add_trials();
	trial->set_gap("missing_block_service");
	trial->set_host("node");
	trial->set_version("core/2");
	trial->set_source("block_io");
	v1::WindowInput input;
	input.mutable_solver_policy()->set_feedback_available(true);
	input.mutable_solver_policy()->add_previous_gaps(trial->gap());
	auto& caps = *input.add_events();
	caps.set_provider("etrace-linux");
	caps.set_host_id("node");
	*caps.mutable_capabilities() = inventory;
	*input.add_events() = target;
	*input.add_events() = proof;
	v1::Diagnosis result;
	*result.mutable_target() = target.id();
	auto& edge = *result.add_edges();
	edge.set_grade(v1::OBSERVED);
	edge.set_rule("R-BIO-01/1");
	edge.set_relation(v1::OBSERVED_ASSOCIATION);
	edge.set_reason("verified_bio_overlap");
	*edge.mutable_prerequisite() = proof.id();
	*edge.mutable_dependent() = wait_event(base, 3).id();
	causality::resolve_probe_trials(result, input, command);
	EXPECT_EQ(result.closed_gaps(), 0u);
	*edge.mutable_dependent() = target.id();
	causality::resolve_probe_trials(result, input, command);
	EXPECT_EQ(result.closed_gaps(), 1u);
	ASSERT_EQ(result.resolved_trials_size(), 1);
	EXPECT_EQ(result.resolved_trials(0).evidence().sequence(), proof.id().sequence());
	EXPECT_EQ(result.resolved_trials(0).dependent().sequence(), target.id().sequence());
	result.add_unknown_reasons(trial->gap());
	causality::resolve_probe_trials(result, input, command);
	EXPECT_EQ(result.closed_gaps(), 0u);
}

TEST(Capture, CohortsAndPeerRankRespectRequestShape) {
	auto event = wait_event();
	v1::FactBatch batch;
	*batch.add_events() = event;
	auto& phase = *batch.add_events()->mutable_workload_phase();
	phase.set_input_tokens(100);
	phase.set_rank(1);
	*phase.mutable_boundary_ref() = event.id();
	agent::policy::Capture capture(0, 0, false);
	agent::policy::HistoryRing ring;
	capture.detect(batch, ring, base);
	EXPECT_EQ(batch.events(0).workload_cohort().size(), 64u);
	const auto shape = causality::workload_shape(phase);
	phase.set_rank(2);
	EXPECT_EQ(shape, causality::workload_shape(phase));
	phase.set_input_tokens(101);
	EXPECT_NE(shape, causality::workload_shape(phase));
	EXPECT_NE(causality::comparison_key(batch.events(0)), causality::comparison_key(event));
}

TEST(Capture, LocalRejectionClearsOnlyAnOutstandingMatchingSource) {
	agent::policy::ProbeAccounting meter;
	v1::PlanAssignment grant;
	grant.set_plan_id("current");
	grant.mutable_plan()->add_sources("sched");
	meter.start(grant);
	v1::Event event;
	event.set_probe_source("sched");
	meter.bind(event);
	meter.reject("previous", "sched");
	meter.reject("current", "block");
	meter.reject(event.capture_ref(), event.probe_source());
	meter.reject(event.capture_ref(), event.probe_source());
	auto totals = meter.finish(grant.plan_id());
	EXPECT_EQ(totals.losses, 1u);
	EXPECT_EQ(totals.deliveries.at("sched").pending(), 0u);
}

TEST(Capture, TerminalAccountingWaitsForLateDeliveryAndCountsRanges) {
	agent::policy::ProbeAccounting meter;
	v1::PlanAssignment grant;
	grant.set_plan_id(std::string(64, 'a'));
	grant.mutable_plan()->add_sources("block");
	grant.mutable_plan()->add_sources("sched");
	meter.start(grant);
	v1::FactBatch batch;
	auto* gap = batch.add_events();
	gap->set_probe_source("block");
	gap->mutable_gap()->set_first_missing(8);
	gap->mutable_gap()->set_last_missing(13);
	meter.bind(*gap);
	meter.record(batch, agent::policy::Delivery::persisted);
	std::jthread sender([&] { meter.record(batch, agent::policy::Delivery::exported); });
	auto totals = meter.finish(grant.plan_id());
	EXPECT_EQ(totals.losses, 6u);
	EXPECT_EQ(totals.deliveries.at("block").pending(), 0u);
	EXPECT_EQ(totals.deliveries.at("block").exported_bytes(), gap->ByteSizeLong());
	EXPECT_EQ(totals.deliveries.at("sched").losses(), 0u);
}

TEST(Capture, AggregateFeedbackRequiresTheActualSourceVersionAndAdvertisedGap) {
	v1::DiagnosisRequest command;
	command.set_capture_ref("plan");
	auto* trial = command.add_trials();
	trial->set_gap("missing_block_service");
	trial->set_source("block_io");
	trial->set_host("node");
	trial->set_version("core/2");
	v1::WindowInput input;
	input.mutable_solver_policy()->set_feedback_available(true);
	input.mutable_solver_policy()->add_previous_gaps(trial->gap());
	auto& proof = *input.add_events();
	proof = wait_event(base, 2);
	proof.set_probe_source("block_io");
	proof.set_capture_ref("plan");
	proof.set_probe_version("core/2");
	auto& caps = *input.add_events();
	caps.set_host_id(proof.host_id());
	caps.set_provider("etrace-linux");
	auto* source = caps.mutable_capabilities()->add_sources();
	source->set_name("block_io");
	source->set_active(true);
	source->set_version("core/1");
	source->add_resolves(trial->gap());
	v1::Diagnosis result;
	*result.mutable_target() = wait_event().id();
	auto* a = result.add_aggregate_edges();
	a->set_grade(v1::SEMANTIC);
	*a->mutable_prerequisite()->mutable_event() = proof.id();
	a->mutable_dependent()->set_aggregate_id("gate");
	auto* b = result.add_aggregate_edges();
	b->set_grade(v1::SEMANTIC);
	b->mutable_prerequisite()->set_aggregate_id("gate");
	*b->mutable_dependent()->mutable_event() = result.target();
	causality::resolve_probe_trials(result, input, command);
	EXPECT_EQ(result.closed_gaps(), 0u);
	source->set_version("core/2");
	causality::resolve_probe_trials(result, input, command);
	EXPECT_EQ(result.closed_gaps(), 0u);
	auto& target = *input.add_events();
	target = wait_event();
	auto& edge = *result.add_edges();
	*edge.mutable_prerequisite() = proof.id();
	*edge.mutable_dependent() = target.id();
	edge.set_grade(v1::SEMANTIC);
	edge.set_rule("R-SCHED-03/1");
	edge.set_relation(v1::THREAD_ORDER);
	causality::resolve_probe_trials(result, input, command);
	EXPECT_EQ(result.closed_gaps(), 0u);
	edge.set_grade(v1::OBSERVED);
	edge.set_rule("R-BIO-01/1");
	edge.set_relation(v1::OBSERVED_ASSOCIATION);
	edge.set_reason("verified_bio_overlap");
	trial->set_host("other");
	causality::resolve_probe_trials(result, input, command);
	EXPECT_EQ(result.closed_gaps(), 0u);
	trial->set_host("node");
	causality::resolve_probe_trials(result, input, command);
	EXPECT_EQ(result.closed_gaps(), 1u);
	auto& aggregate = *result.add_aggregate_nodes();
	aggregate.set_aggregate_id("gate");
	aggregate.set_complete(true);
	auto& ancestor = *input.add_events();
	ancestor = wait_event(base, 3);
	*edge.mutable_dependent() = ancestor.id();
	*a->mutable_prerequisite()->mutable_event() = ancestor.id();
	causality::resolve_probe_trials(result, input, command);
	EXPECT_EQ(result.closed_gaps(), 1u);
	aggregate.set_complete(false);
	causality::resolve_probe_trials(result, input, command);
	EXPECT_EQ(result.closed_gaps(), 0u);
	aggregate.set_complete(true);
	target.set_host_id("other");
	causality::resolve_probe_trials(result, input, command);
	EXPECT_EQ(result.closed_gaps(), 0u);
	target.set_host_id("node");
	source->clear_resolves();
	causality::resolve_probe_trials(result, input, command);
	EXPECT_EQ(result.closed_gaps(), 0u);
}

TEST(Capture, LateDeliveryAmendsOnlyPendingCountersAndKeepsCpuScope) {
	agent::policy::ProbeAccounting meter;
	v1::PlanAssignment grant;
	grant.set_plan_id("first");
	grant.mutable_plan()->add_sources("block_io");
	grant.mutable_plan()->add_sources("sched_detail");
	meter.start(grant);
	v1::FactBatch batch;
	auto& event = *batch.add_events();
	event.set_probe_source("block_io");
	meter.bind(event);
	meter.record_cpu(event.capture_ref(), event.probe_source(), 5000u);
	meter.record_bpf("other", "sched_detail", 3000u);
	meter.record_bpf(event.capture_ref(), event.probe_source(), 120u);
	meter.record(batch, agent::policy::Delivery::persisted);
	v1::PlanOutcome receipt;
	receipt.set_plan_id(grant.plan_id());
	receipt.set_duration_ns(1000000);
	receipt.set_state("EXPIRED");
	receipt.mutable_incremental_cost()->set_rss_bytes(500);
	receipt.set_shared_cost_measurement(true);
	ASSERT_TRUE(meter.finalize(receipt, 0ms));
	meter.published("first");
	ASSERT_EQ(receipt.deliveries_size(), 2);
	EXPECT_EQ(receipt.delivery_revision(), 1u);
	EXPECT_EQ(receipt.deliveries(0).pending(), 1u);
	EXPECT_FALSE(receipt.deliveries(0).incremental_cost().has_export_bytes_per_second());
	EXPECT_EQ(receipt.deliveries(0).incremental_cost().user_cpu_ppm(), 5000u);
	EXPECT_EQ(receipt.deliveries(0).incremental_cost().bpf_cpu_ppm(), 120u);
	EXPECT_FALSE(receipt.deliveries(1).incremental_cost().has_bpf_cpu_ppm());
	EXPECT_EQ(receipt.deliveries(0).cost_scope(), "ingest_thread+bpf_program");
	EXPECT_FALSE(receipt.deliveries(0).incremental_cost().has_rss_bytes());
	EXPECT_FALSE(receipt.deliveries(1).incremental_cost().has_user_cpu_ppm());
	EXPECT_FALSE(meter.correction());
	grant.set_plan_id("second");
	meter.start(grant);
	meter.record(batch, agent::policy::Delivery::exported);
	auto correction = meter.correction();
	ASSERT_TRUE(correction);
	EXPECT_EQ(correction->delivery_revision(), 2u);
	EXPECT_EQ(correction->exported_bytes(), event.ByteSizeLong());
	EXPECT_EQ(correction->deliveries(0).pending(), 0u);
	EXPECT_EQ(correction->deliveries(0).incremental_cost().export_bytes_per_second(), event.ByteSizeLong() * 1000);
	EXPECT_TRUE(collector::valid_delivery_correction(receipt, *correction));
	auto empty = receipt;
	empty.set_delivery_revision(2);
	empty.mutable_deliveries(0)->clear_pending();
	empty.mutable_deliveries(0)->mutable_incremental_cost()->set_export_bytes_per_second(0);
	EXPECT_FALSE(collector::valid_delivery_correction(receipt, empty));
	correction->set_state("REVOKED");
	EXPECT_FALSE(collector::valid_delivery_correction(receipt, *correction));
	correction->set_state("EXPIRED");
	correction->mutable_deliveries(0)->mutable_incremental_cost()->set_bpf_cpu_ppm(5000);
	EXPECT_FALSE(collector::valid_delivery_correction(receipt, *correction));
	correction->mutable_deliveries(0)->mutable_incremental_cost()->set_bpf_cpu_ppm(120);
	correction->mutable_deliveries(0)->mutable_incremental_cost()->set_user_cpu_ppm(5);
	EXPECT_FALSE(collector::valid_delivery_correction(receipt, *correction));
	meter.ack_correction("first");
	EXPECT_FALSE(meter.correction());
	EXPECT_EQ(meter.finish("second").events, 0u);
}

TEST(Capture, ManualRecommendationsBindHostAndCheckTransitivePermissionsAndConflicts) {
	auto caps = wait_event();
	auto add = [&](const char* name) {
		auto* source = caps.mutable_capabilities()->add_sources();
		source->set_name(name);
		source->set_version("2");
		return source;
	};
	auto* base_source = add("base");
	base_source->set_active(true);
	base_source->set_exclusivity_group("sampling");
	auto* dep = add("adapter");
	dep->add_prerequisites("base");
	auto* source = add("driver");
	source->add_resolves("gap");
	source->add_prerequisites("adapter");
	auto* forbidden = add("privileged");
	forbidden->add_resolves("gap");
	forbidden->set_unavailable_reason("permission_denied");
	auto result = causality::probe_recommendations("gap", caps);
	ASSERT_EQ(result.size(), 2u);
	EXPECT_EQ(result[0].host(), "node");
	EXPECT_EQ(result[0].source(), "driver");
	EXPECT_EQ(result[0].action(), "MANUAL_NEXT_RUN");
	ASSERT_EQ(result[0].prerequisites_size(), 2);
	EXPECT_EQ(result[0].prerequisites(0), "base");
	EXPECT_EQ(result[0].prerequisites(1), "adapter");
	EXPECT_EQ(result[1].action(), "UNSUPPORTED");
	EXPECT_EQ(result[1].permission(), "denied");
	dep->set_exclusivity_group("sampling");
	result = causality::probe_recommendations("gap", caps);
	EXPECT_EQ(result[0].action(), "UNSUPPORTED");
	EXPECT_FALSE(result[0].conflicts().empty());
	dep->clear_exclusivity_group();
	dep->set_authorized(false);
	result = causality::probe_recommendations("gap", caps);
	EXPECT_EQ(result[0].permission(), "denied");
	EXPECT_EQ(result[0].action(), "UNSUPPORTED");
	dep->clear_authorized();
	dep->add_prerequisites("driver");
	result = causality::probe_recommendations("gap", caps);
	EXPECT_EQ(result[0].reason(), "dependency_cycle");
}

void check_coverage_backpressure(collector::FactPolicy p, size_t count) {
	struct Sink : collector::Ingester, causality::FactWriter {
		bool ingest(const model::Batch&) override { return true; }
		std::atomic<unsigned> batches{0};
		void write_facts(std::string_view, const v1::FactBatch&) override { ++batches; }
	} sink;
	telemetry::Registry registry(false);
	p.coverage_tokens = {"provider"};
	p.evidence_grants = {{"provider", "train", "node", "etrace-device-coverage"}};
	collector::GrpcHandler handler(sink, collector::Auth({"provider", "sdk"}, false, false), {},
	                               log::Logger::discard(), &sink, "tenant", p, &registry);
	grpcx::ServerConfig sc;
	sc.listen = "127.0.0.1:0";
	sc.graceful_timeout = 1s;
	grpcx::Server server(sc, log::Logger::discard());
	server.register_service(&handler);
	std::jthread listening([&](std::stop_token stop) { server.run(stop); });
	ASSERT_TRUE(testing::wait_for([&] { return server.bound_port() != 0; }));
	auto e = wait_event();
	auto end = e.wait().end();
	e.set_provider("etrace-device-coverage");
	auto* s = e.mutable_device_stall();
	*s->mutable_end() = end;
	s->set_activity_coverage_complete(true);
	e.set_contract_revision(1);
	auto* d = s->mutable_device();
	d->set_scope("node");
	d->set_kind("gpu");
	d->set_generation(1);
	d->set_opaque_id("gpu0");
	*s->mutable_physical_device() = *d;
	*s->mutable_upstream_phase() = wait_event(base, 2).id();
	*s->mutable_blocked_phase() = wait_event(base, 3).id();
	ASSERT_TRUE(causality::valid_device_evidence(e));
	v1::FactBatch b;
	b.set_batch_id("delivery");
	for (size_t i = 0; i < count; ++i) {
		e.mutable_id()->set_sequence(i + 1);
		*b.add_events() = e;
	}
	agent::grpcexp::Options opts;
	opts.target = "127.0.0.1:" + std::to_string(server.bound_port());
	opts.token = "sdk";
	opts.tls.allow_insecure = true;
	EXPECT_THROW(agent::grpcexp::Exporter(opts).export_facts({}, b), agent::PermanentError);
	opts.token = "provider";
	agent::grpcexp::Exporter producer(opts);
	EXPECT_NO_THROW(producer.export_facts({}, b));
	try {
		producer.export_facts({}, b);
		FAIL() << "expected quota rejection";
	} catch (const agent::PermanentError&) {
		FAIL() << "throttling must be retryable";
	} catch (const Error& error) {
		EXPECT_NE(std::string(error.what()).find("code = 8"), std::string::npos);
	}
	EXPECT_EQ(sink.batches.load(), 1u);
	const auto metrics = registry.text();
	EXPECT_NE(metrics.find("etrace_diagnosis_seconds_count"), std::string::npos);
	EXPECT_NE(metrics.find("stage=\"write\""), std::string::npos);
	EXPECT_EQ(metrics.find("job=\"train\""), std::string::npos);
	EXPECT_NE(metrics.find("etrace_collector_fact_throttled_total 1"), std::string::npos);
}

TEST(Capture, TrustedCoverageAndBackpressureOverGrpc) {
	collector::FactPolicy policy;
	policy.job_rate = {true, .01, 2};
	check_coverage_backpressure(policy, 1);
}

TEST(Capture, EventQuotaChargesOnlyAuthorizedBatchesBeforeWriting) {
	collector::FactPolicy policy;
	policy.job_quota.events_per_second = 1;
	policy.job_quota.burst_events = causality::kFactBatchLimit;
	check_coverage_backpressure(policy, causality::kFactBatchLimit);
}

TEST(Capture, KeepsFrozenStartAndRequiresNewWait) {
	agent::policy::Capture session(0, 0, true);
	agent::policy::HistoryRing history(2);
	history.push(wait_event(base - 10000));
	v1::PlanAssignment assignment;
	assignment.set_diagnosis_id(std::string(64, 'b'));
	assignment.set_revision(1);
	assignment.set_expires_ns(base + 500000);
	session.arm(assignment, base, history);
	history.push(wait_event());
	history.push(wait_event());
	v1::FactBatch b;
	*b.add_events() = wait_event(base - 20);
	EXPECT_FALSE(session.detect(b, history, base + 2000));
	*b.add_events() = wait_event(base + 50, 2);
	ASSERT_TRUE(session.detect(b, history, base + 2000));
	EXPECT_EQ(b.trigger().history_begin_ns(), base - 10000);
	EXPECT_EQ(b.trigger().target().sequence(), 2);
	EXPECT_FALSE(session.detect(b, history, base + 3000));
	auto request = collector::capture_request(b, &assignment, base + 2000);
	ASSERT_TRUE(request);
	EXPECT_EQ(request->parent_revision(), 1);
	EXPECT_EQ(request->round(), 1);
	assignment.set_revision(2);
	EXPECT_FALSE(collector::capture_request(b, &assignment, base + 2000));
	assignment.set_revision(1);
	assignment.set_round(3);
	EXPECT_FALSE(collector::capture_request(b, &assignment, base + 2000));
	EXPECT_FALSE(collector::capture_request(b, nullptr, base + 2000));
	session.arm(assignment, base, history);
	session.cancel();
	EXPECT_FALSE(session.detect(b, history, base + 3000));
}
TEST(Capture, TypedStepRequiresExplicitBoundaryToTrigger) {
	agent::policy::HistoryRing history(8);
	agent::policy::Capture session(0, 0, false, {.step_ns = 900});
	v1::FactBatch b;
	auto& e = *b.add_events();
	e = wait_event();
	auto finish = e.wait().end();
	e.set_provider("etrace-workload");
	e.set_contract_revision(1);
	auto& w = *e.mutable_workload_phase();
	*w.mutable_end() = finish;
	w.set_phase("STEP");
	w.set_workload_kind("training");
	w.set_result(v1::SATISFIED);
	w.set_run_key("run");
	w.set_unit_key("step");
	w.set_attempt(1);
	w.set_engine_epoch(1);
	w.set_engine_version("1");
	w.set_measurement_scope("wall");
	EXPECT_FALSE(session.detect(b, history, base + 2000));
	w.mutable_boundary_ref()->set_source_instance("source");
	w.mutable_boundary_ref()->set_sequence(2);
	EXPECT_TRUE(session.detect(b, history, base + 2000));
	EXPECT_TRUE(collector::capture_request(b, nullptr, base + 2000));
	w.clear_boundary_ref();
	EXPECT_FALSE(collector::capture_request(b, nullptr, base + 2000));
}
TEST(Capture, ApplicationLatencyTriggersOnlyWithMatchingLocalBudget) {
	agent::policy::HistoryRing history(8);
	agent::policy::Capture session(0, 0, false, {.ttft_ns = 900});
	auto e = wait_event();
	auto finish = e.wait().end();
	e.set_provider("etrace-pytorch");
	*e.mutable_observation()->mutable_end() = finish;
	e.mutable_observation()->set_kind(v1::ObservedInterval::STEP);
	v1::FactBatch b;
	*b.add_events() = e;
	EXPECT_FALSE(session.detect(b, history, base + 2000));
	b.mutable_events(0)->mutable_observation()->set_kind(v1::ObservedInterval::TTFT);
	EXPECT_TRUE(session.detect(b, history, base + 2000));
	EXPECT_EQ(b.trigger().reason(), "TTFT");
	EXPECT_TRUE(collector::capture_request(b, nullptr, base + 2000));
	b.mutable_trigger()->set_reason("TPOT");
	EXPECT_FALSE(collector::capture_request(b, nullptr, base + 2000));
}
TEST(Capture, LocalAnomalyIsBoundedAndTargetMustBeReal) {
	agent::policy::HistoryRing history(8);
	agent::policy::Capture session(999, 0, false);
	v1::FactBatch b;
	*b.add_events() = wait_event();
	ASSERT_TRUE(session.detect(b, history, base + 2000));
	ASSERT_TRUE(collector::capture_request(b, nullptr, base + 2000));
	EXPECT_FALSE(session.detect(b, history, base + 3000));
	EXPECT_FALSE(collector::capture_request(b, nullptr, base + 301000000000));
	b.mutable_trigger()->mutable_target()->set_sequence(2);
	EXPECT_FALSE(collector::capture_request(b, nullptr, base + 2000));
}
TEST(Capture, P99NeedsEnoughObservationsAndHealthGates) {
	agent::policy::HistoryRing history(8);
	agent::policy::Capture session(0, 999, false);
	v1::FactBatch b;
	for (size_t i = 0; i < 99; ++i)
		*b.add_events() = classified_wait(base, i + 1);
	EXPECT_FALSE(session.detect(b, history, base + 2000));
	b.clear_events();
	*b.add_events() = classified_wait(base, 100);
	ASSERT_TRUE(session.detect(b, history, base + 2000));
	EXPECT_EQ(b.trigger().reason(), "p99");
	agent::policy::CaiTelemetry health;
	health.rss_bytes = 501;
	health.max_rss_bytes = 500;
	EXPECT_FALSE(health.healthy());
}
TEST(HostClock, RejectsAmbiguousSyncAndFrozenClocks) {
	EXPECT_FALSE(
	        agent::parse_sync(
	                R"({"source":"ptp","observed_ns":123,"offset_ns":3,"offset_ns":0,"uncertainty_ns":1})", 124)
	                .synced);
	causality::ClockCalibrator cal;
	cal.add_sample("monotonic", {100, base});
	cal.add_sample("monotonic", {1000100, base});
	EXPECT_FALSE(cal.calibration("monotonic").calibrated);
	cal.add_sample("monotonic", {2000100, base + 1000000});
	cal.add_sample("monotonic", {3000100, base + 2000000});
	ASSERT_TRUE(cal.calibration("monotonic").calibrated);
	cal.add_sample("monotonic", {3000100, base + 3000000});
	EXPECT_FALSE(cal.calibration("monotonic").calibrated);
}

TEST(HostClock, RawBoundsAccumulateAndSdkWallTimeFollowsHostEpoch) {
	agent::FactPipeline pipe({.host_id = "node", .job_id = "train", .clock_error_ns = 200});
	pipe.add_clock_sample("monotonic", {10000, base});
	auto raw = wait_event();
	for (auto* stamp : {raw.mutable_stamp(), raw.mutable_wait()->mutable_end()}) {
		stamp->set_domain("monotonic");
		stamp->set_raw_ns(stamp->normalized_ns() - base + 10000);
		stamp->clear_normalized_ns();
	}
	pipe.set_sync({"chrony", true, 500, 50});
	ASSERT_TRUE(pipe.emit(raw).ok());
	ASSERT_TRUE(pipe.flush({}).ok());
	auto data = pipe.drain_batches(base);
	ASSERT_EQ(data.size(), 1u);
	const auto& first = data[0].events(0);
	EXPECT_EQ(first.stamp().raw_ns(), 10000u);
	EXPECT_EQ(first.stamp().normalized_ns(), base + 500);
	EXPECT_EQ(first.stamp().uncertainty_ns(), 500000 + 200 + 100 + 50);
	EXPECT_EQ(first.wait().end().uncertainty_ns(), first.stamp().uncertainty_ns());
	agent::FactPipeline configured({.host_id = "node", .job_id = "train"});
	configured.add_clock_sample("monotonic", {10000, base});
	configured.add_clock_sample("monotonic", {20000, base + 2000000});
	auto sdk = wait_event();
	for (auto* stamp : {sdk.mutable_stamp(), sdk.mutable_wait()->mutable_end()})
		stamp->set_domain("monotonic");
	ASSERT_TRUE(configured.emit(sdk).ok());
	ASSERT_TRUE(configured.flush({}).ok());
	const auto sdk_batches = configured.drain_batches(base);
	ASSERT_EQ(sdk_batches.size(), 1u);
	EXPECT_EQ(sdk_batches[0].events(0).stamp().calibration_epoch(), configured.epoch());
}

TEST(HostClock, ExternalOffsetsExpireAndNeverGrantFalseCertainty) {
	auto raw = R"({"source":"ptp","observed_ns":1700000000000000000,"offset_ns":-1500,"uncertainty_ns":1000})";
	auto fresh = agent::parse_sync(raw, base + 100);
	ASSERT_TRUE(fresh.synced);
	auto stale = agent::parse_sync(raw, base + 61000000000);
	EXPECT_FALSE(stale.synced);
	EXPECT_FALSE(agent::parse_sync("{}", base).synced);
	agent::FactPipeline pipe({.host_id = "node", .job_id = "train"});
	pipe.set_sync(fresh);
	ASSERT_TRUE(pipe.emit(wait_event()).ok());
	pipe.set_sync(stale);
	ASSERT_TRUE(pipe.emit(wait_event(base + 1500, 2)).ok());
	ASSERT_TRUE(pipe.flush({}).ok());
	auto batches = pipe.drain_batches(base);
	ASSERT_EQ(batches.size(), 1);
	ASSERT_EQ(batches[0].events_size(), 2);
	const auto& first = batches[0].events(0);
	const auto& last = batches[0].events(1);
	EXPECT_EQ(first.stamp().normalized_ns(), base - 1500);
	EXPECT_GE(first.stamp().uncertainty_ns(), 1100);
	EXPECT_FALSE(causality::time_range(last.stamp()));
	EXPECT_NE(first.stamp().calibration_epoch(), last.stamp().calibration_epoch());
	EXPECT_EQ(causality::elapsed(first.stamp(), first.wait().end()), 1000u);
}
TEST(Capture, DeliveryRangesSeparateHolesAndSources) {
	v1::FactBatch b;
	for (auto n : {4, 1, 2, 2})
		*b.add_events() = wait_event(base + n, n);
	auto* event = b.add_events();
	*event = wait_event();
	event->mutable_id()->set_source_instance("other");
	auto gaps = agent::delivery_gaps(b, "loss");
	ASSERT_EQ(gaps.size(), 3);
	EXPECT_EQ(gaps.back().affected_source(), "sched");
	EXPECT_EQ(gaps[1].first_missing(), 1);
	EXPECT_EQ(gaps[1].last_missing(), 2);
	EXPECT_EQ(gaps[1].first_time_ns(), base + 1);
	EXPECT_EQ(gaps[1].last_time_ns(), base + 1002);
}
}  // namespace
}  // namespace etrace

namespace etrace {
namespace {
TEST(Capture, PercentileSeparatesWaitFamiliesAndDeduplicatesFacts) {
	agent::policy::HistoryRing history(8);
	agent::policy::Capture session(0, 999, false);
	v1::FactBatch b;
	for (unsigned i = 1; i < 100; ++i)
		*b.add_events() = classified_wait(base, i);
	*b.add_events() = classified_wait(base, 99);
	auto& other = *b.add_events();
	other = classified_wait(base, 100);
	other.mutable_wait()->set_completion_relation(v1::LOCK_RELEASE);
	EXPECT_FALSE(session.detect(b, history, base + 2000));
	b.clear_events();
	*b.add_events() = classified_wait(base, 101);
	ASSERT_TRUE(session.detect(b, history, base + 2000));
	for (auto& id : b.trigger().samples())
		EXPECT_NE(id.sequence(), 100u);
}
TEST(Capture, PercentileUsesTheLastSampleInTheWholeBatch) {
	agent::policy::HistoryRing history(8);
	agent::policy::Capture session(0, 999, false);
	v1::FactBatch batch;
	for (size_t i = 1; i <= 101; ++i)
		*batch.add_events() = classified_wait(base + i, i);
	ASSERT_TRUE(session.detect(batch, history, base + 2000));
	EXPECT_EQ(batch.trigger().samples(0).sequence(), 2u);
	EXPECT_EQ(batch.trigger().target().sequence(), 101u);
}

TEST(Capture, P99RetainsNewestByEventTimeAndBindsWorkload) {
	agent::policy::HistoryRing history(8);
	agent::policy::Capture session(0, 999, false, {}, "decode-short");
	v1::FactBatch batch;
	for (size_t i = 100; i > 1; --i)
		*batch.add_events() = classified_wait(base + i, i);
	EXPECT_FALSE(session.detect(batch, history, base + 2000));
	batch.Clear();
	*batch.add_events() = classified_wait(base + 101, 101);
	ASSERT_TRUE(session.detect(batch, history, base + 2001));
	EXPECT_EQ(batch.trigger().samples(0).sequence(), 2u);
	EXPECT_EQ(batch.trigger().samples(99).sequence(), 101u);
	v1::WindowInput input;
	for (size_t i = 1; i <= 101; ++i) {
		auto& event = *input.add_events();
		event = classified_wait(base + i, i);
		event.set_workload_class("decode-short");
	}
	EXPECT_TRUE(collector::verify_samples(input, batch.trigger(), batch.events(0)));
	auto& inserted = *input.add_events();
	inserted = classified_wait(base + 88, 200);
	inserted.set_workload_class("decode-short");
	EXPECT_FALSE(collector::verify_samples(input, batch.trigger(), batch.events(0)));
	inserted.set_workload_class("decode-long");
	EXPECT_TRUE(collector::verify_samples(input, batch.trigger(), batch.events(0)));
	batch.mutable_trigger()->set_workload_class("decode-long");
	EXPECT_FALSE(collector::capture_request(batch, nullptr, base + 2002));
}

TEST(Capture, PercentileCarriesReproducibleWindowAndCollectorFloor) {
	agent::policy::HistoryRing history(8);
	agent::policy::Capture session(0, 999, false);
	v1::FactBatch batch;
	for (size_t i = 1; i <= 100; ++i)
		*batch.add_events() = classified_wait(base, i);
	ASSERT_TRUE(session.detect(batch, history, base + 2000));
	const auto& t = batch.trigger();
	EXPECT_EQ(t.sample_count(), 100u);
	EXPECT_EQ(t.quantile_method(), "nearest_rank");
	EXPECT_EQ(t.quantile_ns(), 1000u);
	EXPECT_EQ(t.sample_window_begin_ns(), base);
	EXPECT_EQ(t.sample_window_end_ns(), base + 2000);
	EXPECT_FALSE(t.workload_class().empty());
	EXPECT_FALSE(collector::capture_request(batch, nullptr, base + 2001, {.p99_ns = 1001}));
	EXPECT_TRUE(collector::capture_request(batch, nullptr, base + 2001, {.p99_ns = 999}));
	batch.mutable_trigger()->set_sample_count(99);
	EXPECT_FALSE(collector::capture_request(batch, nullptr, base + 2001, {.p99_ns = 999}));
}
TEST(Capture, LockAcquisitionAndItsWaitHaveTheSameFamilyButExcludeOtherModes) {
	auto acquisition = wait_event();
	acquisition.mutable_synchronization()->set_action(v1::Synchronization::ACQUIRE);
	acquisition.add_resources()->set_kind("lock");
	auto wait = acquisition;
	wait.mutable_wait()->set_mode(v1::ALL);
	wait.mutable_wait()->set_completion_relation(v1::LOCK_RELEASE);
	const auto expected = causality::comparison_key(acquisition);
	EXPECT_EQ(causality::comparison_key(wait), expected);
	acquisition.mutable_synchronization()->set_action(v1::Synchronization::RELEASE);
	EXPECT_NE(causality::comparison_key(acquisition), expected);
	wait.mutable_wait()->set_mode(v1::ANY);
	EXPECT_NE(causality::comparison_key(wait), expected);
	wait.mutable_wait()->set_mode(v1::ALL);
	auto& mode = *wait.add_resources();
	mode.set_kind("lock_mode");
	mode.set_opaque_id("read");
	const auto shared = causality::comparison_key(wait);
	mode.set_opaque_id("write");
	EXPECT_NE(causality::comparison_key(wait), shared);
}

TEST(Capture, ComparableReproductionBoundToGrantAndWaitFamily) {
	agent::policy::HistoryRing history(8);
	agent::policy::Capture session(0, 0, true);
	v1::PlanAssignment plan;
	plan.set_diagnosis_id(std::string(64, 'b'));
	plan.set_plan_id(std::string(64, 'e'));
	plan.set_revision(2);
	plan.set_policy_epoch(3);
	plan.set_fence(5);
	plan.set_grant_start_ns(base);
	plan.set_expires_ns(base + 200000);
	plan.mutable_plan()->set_host("node");
	auto parent = classified_wait(base - 5000);
	parent.add_resources()->set_kind("lock");
	plan.mutable_plan()->set_comparison(causality::comparison_key(parent));
	session.arm(plan, base, history);
	v1::FactBatch b;
	*b.add_events() = classified_wait(base + 50, 2);
	EXPECT_FALSE(session.detect(b, history, base + 2000));
	b.mutable_events(0)->add_resources()->set_kind("lock");
	ASSERT_TRUE(session.detect(b, history, base + 2000));
	auto request = collector::capture_request(b, &plan, base + 2100);
	ASSERT_TRUE(request);
	EXPECT_EQ(request->capture_ref(), plan.plan_id());
	EXPECT_EQ(b.events(0).capture_ref(), plan.plan_id());
	b.mutable_trigger()->set_fence(4);
	EXPECT_FALSE(collector::capture_request(b, &plan, base + 2100));
}
}  // namespace
}  // namespace etrace

namespace etrace {
namespace {
TEST(Capture, OrdinaryCredentialsBindJobHostProviderAndRawPayload) {
	struct Sink : collector::Ingester, causality::FactWriter {
		bool ingest(const model::Batch&) override { return true; }
		std::atomic<unsigned> batches{0};
		void write_facts(std::string_view, const v1::FactBatch&) override { ++batches; }
	} sink;
	collector::FactPolicy p;
	p.evidence_grants = {{"sdk", "train", "node", "etrace-cupti"}};
	collector::GrpcHandler handler(sink, collector::Auth({"sdk", "other"}, false, false), {},
	                               log::Logger::discard(), &sink, "tenant", p);
	grpcx::ServerConfig sc;
	sc.listen = "127.0.0.1:0";
	sc.graceful_timeout = 1s;
	grpcx::Server server(sc, log::Logger::discard());
	server.register_service(&handler);
	std::jthread listening([&](std::stop_token stop) { server.run(stop); });
	ASSERT_TRUE(testing::wait_for([&] { return server.bound_port() != 0; }));
	agent::grpcexp::Options opts;
	opts.target = "127.0.0.1:" + std::to_string(server.bound_port());
	opts.token = "sdk";
	opts.tls.allow_insecure = true;
	agent::grpcexp::Exporter producer(opts);
	v1::FactBatch b;
	b.set_batch_id("delivery");
	auto& event = *b.add_events();
	event = wait_event();
	EXPECT_THROW(producer.export_facts({}, b), agent::PermanentError);
	event.set_provider("etrace-cupti");
	EXPECT_NO_THROW(producer.export_facts({}, b));
	event.set_host_id("remote");
	EXPECT_THROW(producer.export_facts({}, b), agent::PermanentError);
	event.set_host_id("node");
	event.set_job_id("other");
	EXPECT_THROW(producer.export_facts({}, b), agent::PermanentError);
	event.set_job_id("train");
	opts.token = "other";
	EXPECT_THROW(agent::grpcexp::Exporter(opts).export_facts({}, b), agent::PermanentError);
	auto& edge = *event.add_dependencies();
	*edge.mutable_prerequisite() = wait_event(base, 2).id();
	edge.set_relation(v1::THREAD_ORDER);
	EXPECT_THROW(producer.export_facts({}, b), agent::PermanentError);
	EXPECT_EQ(sink.batches.load(), 1u);
}

TEST(Capture, OnlineProfileRequiresSameKernelGapAndVersion) {
	v1::ProbeProfile profile;
	profile.set_kernel("k");
	profile.set_workload("training");
	profile.set_job_id("job");
	profile.set_version("v1");
	auto& source = *profile.add_sources();
	source.set_name("probe");
	source.set_gap("missing");
	source.set_version("1");
	v1::PlanAssignment plan;
	auto& trial = *plan.add_feedback();
	plan.set_feedback_profile(causality::profile_key(profile));
	trial.set_profile(plan.feedback_profile());
	trial.set_source(source.name());
	trial.set_gap(source.gap());
	trial.set_version(source.version());
	trial.set_attempts(31);
	trial.set_resolved(11);
	trial.set_host("other");
	causality::apply_probe_feedback(profile, plan, "node");
	EXPECT_EQ(source.attempts(), 0u);
	trial.set_host("node");
	causality::apply_probe_feedback(profile, plan, "node");
	EXPECT_EQ(source.attempts(), 31u);
	EXPECT_EQ(source.resolved(), 11u);
	profile.set_kernel("other");
	causality::apply_probe_feedback(profile, plan);
	EXPECT_EQ(source.attempts(), 31u);
	auto absent = causality::probe_recommendation("missing_device_coverage");
	EXPECT_EQ(absent.action(), "UNSUPPORTED");
	EXPECT_EQ(absent.reason(), "missing_versioned_capability");
	EXPECT_EQ(causality::probe_recommendation("clock_unbounded").action(), "UNSUPPORTED");
	v1::CapabilitySnapshot inventory;
	auto& probe = *inventory.add_sources();
	probe.set_name("messages");
	probe.set_version("v2");
	probe.add_resolves("missing_protocol_ack");
	EXPECT_EQ(causality::probe_recommendation("missing_protocol_ack", {&inventory}).action(), "MANUAL_NEXT_RUN");
	probe.set_unavailable_reason("unsupported");
	EXPECT_EQ(causality::probe_recommendation("missing_protocol_ack", {&inventory}).action(), "UNSUPPORTED");
	EXPECT_NE(causality::plan_identifier("id", 1, {}, 7), causality::plan_identifier("id", 1, {}, 9));
}
}  // namespace
}  // namespace etrace
