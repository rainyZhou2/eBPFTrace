#include <fstream>
#include <iostream>

#include <google/protobuf/io/coded_stream.h>

#include "model/offcpu_evidence.h"
#include "recorder/archive.h"
#include "toolkit/run_inventory.h"
#include "toolkit/window_builder.h"
#include "wire/wire.h"

#ifdef ETRACE_TEST_RECORD_LEDGER
void record_sdk_archive(const std::filesystem::path&, const etrace::toolkit::RunInventory&, std::string_view);
#endif

namespace {
using namespace etrace;
namespace pb = recorder::pb;
namespace f = causality::v1;
namespace fs = std::filesystem;
constexpr int64_t begin_ns = 100000000000;
constexpr int64_t offset_ns = 5000;

void stamp(f::ClockStamp& time, int64_t raw) {
	time.set_domain("unix");
	time.set_calibration_epoch(1);
	time.set_raw_ns(raw);
	time.set_normalized_ns(raw + offset_ns);
	time.set_uncertainty_ns(10);
}

model::Batch profile(const pb::CaptureMetadata& meta) {
	model::Batch b;
	b.id = "wait";
	b.resource.node = meta.host_id();
	b.resource.agent_id = meta.session_id();
	b.evidence_job = meta.job_id();
	b.window_start = from_unix_nano(begin_ns);
	b.window_end = from_unix_nano(begin_ns + 100000000);
	auto& event = b.events.emplace_back();
	event.start = b.window_start;
	event.end = b.window_start + std::chrono::milliseconds(84 - meta.rank() * 10);
	event.reason = model::OffCPUReason::blocked;
	event.task.pid = meta.target_pid();
	event.task.tid = event.task.pid + 1;
	event.evidence_id = model::offcpu_evidence_id(b, meta.job_id(), 0);
	return b;
}

void delivery_report(f::FactBatch& batch, std::string_view mode) {
	const auto& event = batch.events(0);
	auto& marker = *batch.add_events();
	marker.set_schema_version(1);
	marker.set_host_id(event.host_id());
	marker.set_job_id(event.job_id());
	marker.mutable_id()->set_source_instance("attestor");
	marker.mutable_id()->set_sequence(1);
	stamp(*marker.mutable_stamp(), begin_ns + 90000000);
	*marker.add_resources() = event.resources(0);
	if (mode.starts_with("manifest-")) {
		marker.set_provider("etrace-device-coverage");
		auto& m = *marker.mutable_coverage_manifest();
		*m.mutable_scope() = event.resources(0);
		m.set_source(event.id().source_instance());
		m.set_epoch(1);
		m.set_close_kind(f::CoverageManifest::NATURAL_COMPLETION);
		m.set_first_seq(1);
		m.set_last_seq(1);
		m.set_event_count(1);
		m.set_agent_received(mode == "manifest-short-read" ? 0 : 1);
		m.set_agent_persisted(mode == "manifest-short-write" ? 0 : m.agent_received());
		m.set_dropped(mode == "manifest-drop" ? 1 : 0);
		m.set_sampled(mode == "manifest-sampled");
		*m.mutable_watermark() = event.observation().end();
	} else {
		marker.set_provider("etrace-cupti");
		marker.mutable_activity()->set_activity_kind("coverage_heartbeat");
		auto& pulse = *marker.mutable_activity()->mutable_coverage_heartbeat();
		pulse.set_source(event.id().source_instance());
		pulse.set_epoch(1);
		pulse.set_last_seq(1);
		pulse.set_event_count(1);
		pulse.set_agent_received(1);
		pulse.set_agent_persisted(mode == "heartbeat-backlog" ? 0 : mode == "heartbeat-overcount" ? 2 : 1);
		pulse.set_dropped(mode == "heartbeat-drop" ? 1 : 0);
		pulse.set_invalidated(mode == "heartbeat-invalidated");
		*pulse.mutable_watermark() = event.observation().end();
	}
}

f::FactBatch facts(const pb::CaptureMetadata& meta, const toolkit::Member& member, const model::Batch& b,
                   std::string_view mode) {
	f::FactBatch batch;
	batch.set_batch_id("events");
	const auto& wait = b.events.at(0);
	auto& event = *batch.add_events();
	event.set_schema_version(1);
	event.set_host_id(meta.host_id());
	event.set_job_id(meta.job_id());
	event.set_provider("etrace.offcpu");
	event.mutable_id()->set_source_instance("rank-" + std::to_string(mode == "cross-owner" ? 0 : member.rank));
	event.mutable_id()->set_sequence(1);
	auto& actor = *event.mutable_actor();
	actor.set_kind("thread");
	actor.set_scope(meta.host_id());
	actor.set_opaque_id(std::to_string(wait.task.pid) + ":" + std::to_string(wait.task.tid));
	actor.set_generation(7);
	stamp(*event.mutable_stamp(), unix_nano(wait.start));
	auto& obs = *event.mutable_observation();
	stamp(*obs.mutable_end(), unix_nano(wait.end));
	obs.set_kind(f::ObservedInterval::OFF_CPU_BLOCKED);
	obs.set_evidence_ref(wait.evidence_id);
	if (mode == "cross-epoch")
		obs.mutable_end()->set_calibration_epoch(2);
	if (!member.device.empty() && mode != "no-device") {
		auto& resource = *event.add_resources();
		resource.set_kind("gpu");
		resource.set_scope(meta.host_id());
		resource.set_opaque_id(member.device);
		resource.set_generation(member.generation + (mode == "generation"));
	}
	if (mode == "group") {
		auto& other = *batch.add_events();
		other = event;
		other.mutable_id()->set_sequence(2);
		other.mutable_collective()->set_group_uuid("different");
		other.mutable_collective()->set_membership_epoch(7);
	}
	if (mode == "sequence-gap") {
		auto& other = *batch.add_events();
		other = event;
		other.mutable_id()->set_sequence(3);
	}
	if (mode.starts_with("manifest-") || mode.starts_with("heartbeat-"))
		delivery_report(batch, mode);
	return batch;
}

void add_arrivals(f::FactBatch& batch, const pb::CaptureMetadata& meta, const toolkit::RunInventory& run) {
	const auto rank = meta.rank();
	for (uint64_t sequence = 1; sequence <= 3; ++sequence) {
		auto& event = *batch.add_events();
		event.set_schema_version(1);
		event.set_provider("etrace-pytorch");
		event.set_job_id(run.job_id);
		event.set_host_id(meta.host_id());
		event.mutable_id()->set_source_instance("sdk-" + std::to_string(rank));
		event.mutable_id()->set_sequence(sequence);
		const bool late = (sequence == 1 && rank == 0) || (sequence == 2 && rank == 3) ||
		                  (sequence == 3 && (rank == 1 || rank == 3));
		stamp(*event.mutable_stamp(), begin_ns + sequence * 10000 + (late ? 1000 : 0));
		auto& scope = *event.mutable_execution_scope();
		scope.set_host_boot_id(meta.boot_id());
		scope.set_host_tgid(meta.target_pid());
		scope.set_namespace_tgid(meta.target_pid());
		scope.set_pid_namespace(9);
		auto& process = *scope.mutable_process();
		process.set_kind("process");
		process.set_scope(meta.host_id());
		process.set_opaque_id(meta.boot_id() + ":" + std::to_string(meta.target_pid()));
		process.set_generation(std::stoull(meta.process_generation()));
		auto& op = *event.mutable_collective();
		op.set_group_uuid(run.group_uuid);
		op.set_membership_epoch(std::stoull(run.membership_epoch));
		op.set_rank(rank);
		op.set_rank_space(f::RANK_GLOBAL);
		op.set_phase(f::HOST_ARRIVAL);
		op.set_sequence_namespace("training");
		op.set_sequence(sequence);
		op.mutable_operation()->set_name("all_reduce");
		op.mutable_operation()->set_count(1);
		op.mutable_operation()->set_dtype("float32");
		op.set_bytes(4);
		for (auto expected : run.expected)
			op.add_members(expected);
	}
}

void clock_sample(recorder::ArchiveWriter& writer, std::string_view mode) {
	if (mode == "no-clock")
		return;
	pb::ClockEvidence sample;
	sample.set_host_id(mode == "clock-host" ? "foreign" : writer.metadata().host_id());
	sample.set_boot_id(writer.metadata().boot_id());
	sample.set_epoch(1);
	sample.set_source("ptp");
	sample.set_monotonic_ns(100000);
	sample.set_unix_ns(begin_ns - (mode == "stale" ? 31000000000LL : 0));
	sample.set_synchronized(mode != "unsynced");
	sample.set_offset_ns(offset_ns);
	sample.set_error_ns(10);
	writer.append(pb::CLOCK_EVIDENCE, sample.SerializeAsString(), "sample", "clock");
	if (mode == "rollback" || mode == "offset-jump" || mode == "clock-changed" || mode == "wall-step") {
		sample.set_monotonic_ns(200000);
		sample.set_unix_ns(begin_ns + (mode == "rollback" ? -100000 : 100000));
		if (mode == "wall-step")
			sample.set_unix_ns(begin_ns + 20000000000LL);
		if (mode == "offset-jump")
			sample.set_offset_ns(offset_ns + 21);
		if (mode == "clock-changed")
			sample.set_source("chrony");
		writer.append(pb::CLOCK_EVIDENCE, sample.SerializeAsString(), "second", "clock");
	}
}

f::FactBatch member_archive(const fs::path& dir, const toolkit::RunInventory& run, const toolkit::Member& member,
                            std::string_view scenario) {
	const auto rank = member.rank;
	const auto mode = rank == 0 ? scenario : "normal";
	pb::CaptureMetadata meta;
	meta.set_tenant(run.tenant);
	meta.set_job_id(run.job_id);
	meta.set_run_id(mode == "wrong-run" ? "foreign-run" : run.run_id);
	meta.set_session_id("session-" + std::to_string(rank));
	meta.set_boot_id(mode == "wrong-boot" ? "foreign-boot" : member.boot_id);
	meta.set_process_generation(member.process_generation);
	meta.set_target_pid(100 + rank * 2);
	meta.set_host_id(member.host_id);
	meta.set_scope(scenario == "arrivals" ? "pidns:9" : "synthetic");
	meta.set_rank(mode == "wrong-rank" ? 1 : rank);
	meta.set_inventory_digest(run.digest);
	meta.set_effective_policy(mode == "mixed" ? "different" : "normal");
	recorder::ArchiveWriter writer(dir / member.file, meta);
	auto b = profile(meta);
	auto batch = facts(meta, member, b, rank == 2 && scenario == "cross-owner" ? scenario : mode);
	if (scenario == "arrivals")
		add_arrivals(batch, meta, run);
	v1::Batch profile_batch;
	wire::to_proto(b, profile_batch);
	if (mode == "profile-host")
		profile_batch.mutable_resource()->set_node("other");
	writer.append(pb::BATCH, profile_batch.SerializeAsString(), b.id);
	if (mode == "profile-duplicate" || mode == "profile-conflict") {
		if (mode == "profile-conflict")
			profile_batch.mutable_events(0)->mutable_task()->set_comm("different");
		writer.append(pb::BATCH, profile_batch.SerializeAsString(), b.id, "retry");
	}
	clock_sample(writer, mode);
	if (mode != "profile-only") {
		pb::FrameEntry frame;
		frame.set_kind(pb::FACT_BATCH);
		frame.set_stream_id("events");
		frame.set_generation(1);
		frame.set_required(true);
		frame.set_session_id(mode == "foreign-frame-session" ? "previous-session" : meta.session_id());
		if (mode != "unknown-receive") {
			frame.set_received_begin_ns(begin_ns + 150000000);
			frame.set_received_end_ns(mode == "late-receive" ? begin_ns + 2000000000
			                                                 : frame.received_begin_ns());
		}
		frame.set_batch_or_object_id(batch.batch_id());
		writer.append(frame, batch.SerializeAsString());
		if (mode == "paged") {
			auto event = batch.events(0);
			event.clear_actor();
			event.clear_resources();
			auto& execution = *event.mutable_execution();
			execution.set_kind(f::CPU_EXECUTION);
			execution.set_predecessors_complete(true);
			stamp(*execution.mutable_end(), begin_ns + 84000000);
			for (int source = 3; source >= 0; --source) {
				event.mutable_id()->set_source_instance("background-" + std::to_string(source));
				for (int block = 49; block >= 0; --block) {
					f::FactBatch extra;
					extra.set_batch_id("page-" + std::to_string(source) + "-" +
					                   std::to_string(block));
					for (int n = 1000; n > 0; --n) {
						event.mutable_id()->set_sequence(block * 1000 + n);
						*extra.add_events() = event;
					}
					frame.set_batch_or_object_id(extra.batch_id());
					writer.append(frame, extra.SerializeAsString());
				}
			}
		}
		if (mode == "duplicate" || mode == "conflict") {
			auto other = batch;
			other.set_batch_id("retry");
			if (mode == "conflict")
				other.mutable_events(0)->set_flags(1);
			frame.set_batch_or_object_id(other.batch_id());
			writer.append(frame, other.SerializeAsString());
		}
		if (mode == "wire-conflict") {
			f::FactBatch retry;
			retry.set_batch_id("retry");
			auto body = retry.SerializeAsString();
			auto event = batch.events(0).SerializeAsString();
			event.append("\x58\x00", 2);
			uint8_t header[6] = {0x12};
			auto* end =
			        google::protobuf::io::CodedOutputStream::WriteVarint32ToArray(event.size(), header + 1);
			body.append(reinterpret_cast<const char*>(header), end - header);
			body += event;
			frame.set_batch_or_object_id(retry.batch_id());
			writer.append(frame, body);
		}
		if (mode == "bad-manifest") {
			auto window = toolkit::build_windows({batch}, run.tenant, run.job_id).at(0);
			window.mutable_manifest()->set_fact_count(42);
			writer.append(pb::WINDOW_INPUT, window.SerializeAsString(), "prior");
		}
	}
	writer.finish();
	return batch;
}
}  // namespace

int main(int argc, char** argv) try {
	if (argc != 3)
		return 2;
	const fs::path file(argv[1]);
	const auto run = etrace::toolkit::read_inventory(file);
#ifdef ETRACE_TEST_RECORD_LEDGER
	if (std::string_view(argv[2]).starts_with("record-")) {
		record_sdk_archive(file.parent_path(), run, argv[2]);
		return 0;
	}
#endif
	if (std::string_view(argv[2]) == "validate")
		return 0;
	std::vector<f::FactBatch> input;
	for (const auto& [_, member] : run.inputs)
		input.push_back(member_archive(file.parent_path(), run, member, argv[2]));
	if (std::string_view(argv[2]) != "normal" && std::string_view(argv[2]) != "duplicate" &&
	    std::string_view(argv[2]) != "profile-duplicate")
		return 0;
	const auto expected = etrace::toolkit::build_windows(input, run.tenant, run.job_id, {}, true);
	for (size_t i = 0; i < expected.size(); ++i) {
		std::ofstream out(file.parent_path() / ("reference-" + std::to_string(i) + ".pb"), std::ios::binary);
		if (!expected[i].SerializeToOstream(&out) || !out.flush())
			return 1;
	}
	return 0;
} catch (const std::exception& e) {
	std::cerr << e.what() << '\n';
	return 1;
}
