#include <fstream>
#include <iostream>

#include "model/offcpu_evidence.h"
#include "platform/digest.h"
#include "toolkit/analyze.h"
#include "toolkit/window_builder.h"
#include "wire/wire.h"

using namespace etrace;
namespace archive_v1 = recorder::pb;
namespace fact = causality::v1;

int main(int argc, char** argv) try {
	if (argc != 2)
		return 2;
	auto dir = std::filesystem::path(argv[1]);
	archive_v1::CaptureMetadata meta;
	meta.set_archive_uuid("76b096d518cb4f9498e5524cab9aed79");
	meta.set_tenant("lab");
	meta.set_job_id("train-42.1");
	meta.set_run_id("synthetic-run");
	meta.set_session_id("session-a");
	meta.set_boot_id("boot-a");
	meta.set_process_generation("7");
	meta.set_host_id("node-a");
	meta.set_scope("synthetic");
	meta.set_rank(0);
	meta.set_build_version("synthetic-v1");
	meta.add_expected_sources("a-offcpu");
	auto path = dir / "wait.etrace";
	recorder::ArchiveWriter writer(path, meta);
	model::Batch b;
	b.resource.node = meta.host_id();
	b.resource.agent_id = meta.session_id();
	b.id = "batch-1";
	b.evidence_job = meta.job_id();
	b.window_start = from_unix_nano(1000000000);
	b.window_end = from_unix_nano(1100000000);
	auto& ev = b.events.emplace_back();
	ev.start = b.window_start;
	ev.end = ev.start + 84ms;
	ev.reason = model::OffCPUReason::blocked;
	ev.task.pid = 42;
	ev.task.tid = 43;
	ev.task.comm = "worker";
	ev.stack.emplace_back().function = "read_block";
	ev.chain.emplace_back().task.comm = "io-worker";
	ev.chain.back().wake_evidence = model::Evidence::observed;
	ev.chain.emplace_back().task.comm = "completion";
	ev.chain.back().wake_evidence = model::Evidence::inferred;
	ev.evidence_id = model::offcpu_evidence_id(b, b.evidence_job, 0);
	v1::Batch batch;
	wire::to_proto(b, batch);
	writer.append(archive_v1::BATCH, batch.SerializeAsString(), batch.id());
	fact::FactBatch facts;
	facts.set_batch_id("facts-1");
	auto& e = *facts.add_events();
	e.set_schema_version(1);
	e.set_host_id(meta.host_id());
	e.set_job_id(meta.job_id());
	e.set_provider("etrace.offcpu");
	e.mutable_id()->set_source_instance("a-offcpu");
	e.mutable_id()->set_sequence(1);
	auto& actor = *e.mutable_actor();
	actor.set_kind("thread");
	actor.set_scope(meta.host_id());
	actor.set_opaque_id("42:43");
	actor.set_generation(7);
	auto stamp = [](auto* t, Time when) {
		t->set_domain("unix");
		t->set_raw_ns(unix_nano(when));
		t->set_normalized_ns(unix_nano(when));
		t->set_uncertainty_ns(0);
		t->set_calibration_epoch(1);
	};
	stamp(e.mutable_stamp(), ev.start);
	stamp(e.mutable_observation()->mutable_end(), ev.end);
	e.mutable_observation()->set_kind(fact::ObservedInterval::OFF_CPU_BLOCKED);
	e.mutable_observation()->set_evidence_ref(ev.evidence_id);
	writer.append(archive_v1::FACT_BATCH, facts.SerializeAsString(), facts.batch_id());
	const auto windows = toolkit::build_windows({facts}, meta.tenant(), meta.job_id());
	const auto bytes = windows.at(0).SerializeAsString();
	writer.append(archive_v1::WINDOW_INPUT, bytes, sha256_hex(bytes));
	const auto id = writer.finish();
	recorder::ArchiveReader reader(path);
	auto result = toolkit::analyze(reader);
	if (id != reader.id() || result.at("observations").at(0).at("original_wait").at("duration_ns") != "84000000")
		return 1;
	std::cout << toolkit::encode(result, {}) << '\n';
	return 0;
} catch (const std::exception& e) {
	std::cerr << e.what() << '\n';
	return 1;
}
