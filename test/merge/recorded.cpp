#include <unistd.h>

#include <future>
#include <thread>

#include "agent/source/process_scope.h"
#include "agent/source/sdk_socket.h"
#include "capture/batch_tap.h"
#include "toolkit/run_inventory.h"

namespace {
using namespace etrace;
using namespace std::chrono_literals;
namespace recording = recorder::pb;
namespace f = causality::v1;

struct Receiver final : causality::IEventSink {
	std::promise<f::Event> sample;
	causality::Status emit(f::Event event) override {
		sample.set_value(std::move(event));
		return {};
	}
	causality::Status flush(std::stop_token) override { return {}; }
};

f::Event receive(const std::filesystem::path& dir, const toolkit::RunInventory& run, uint32_t pid) {
	telemetry::Registry metrics(false);
	Receiver sink;
	agent::SdkSocket socket(dir / "events.sock", run.at(0).host_id, sink, metrics, 0, 0, pid, run.job_id);
	auto event = sink.sample.get_future();
	std::exception_ptr failure;
	std::jthread reader([&](std::stop_token stop) {
		try {
			socket.run(stop);
		} catch (...) {
			failure = std::current_exception();
		}
	});
	const auto status = event.wait_for(3s);
	reader.request_stop();
	reader.join();
	if (failure)
		std::rethrow_exception(failure);
	if (status != std::future_status::ready)
		throw Error("no SDK event received");
	return event.get();
}
}  // namespace

void record_sdk_archive(const std::filesystem::path& dir, const toolkit::RunInventory& run, std::string_view mode) {
	const auto& member = run.at(0);
	const auto pid = static_cast<uint32_t>(::getppid());
	f::ExecutionScope target;
	if (!agent::read_process_scope("/proc/" + std::to_string(pid), member.boot_id, member.host_id, pid, target))
		throw Error("cannot inspect SDK producer");
	auto event = receive(dir, run, pid);
	if (!causality::valid(event) || !causality::same_process(event.execution_scope(), target))
		throw Error("invalid SDK process evidence");
	recording::CaptureMetadata meta;
	meta.set_tenant(run.tenant);
	meta.set_job_id(run.job_id);
	meta.set_run_id(run.run_id);
	meta.set_session_id("recorded-session");
	meta.set_host_id(member.host_id);
	meta.set_boot_id(member.boot_id);
	meta.set_process_generation(std::to_string(target.process().generation()));
	meta.set_scope("pidns:" + std::to_string(target.pid_namespace()));
	meta.set_target_pid(pid);
	meta.set_rank(0);
	meta.set_inventory_digest(run.digest);
	meta.set_effective_policy("linux=true");
	meta.add_expected_sources("sdk");
	meta.add_gaps("device_process_binding_unverified");
	if (mode == "record-loss")
		meta.add_gaps("target_identity_lost");
	if (mode == "record-no-scope")
		event.clear_execution_scope();
	if (mode == "record-wrong-namespace")
		event.mutable_execution_scope()->set_pid_namespace(target.pid_namespace() + 1);
	recorder::ArchiveWriter writer(dir / member.file, meta);
	capture::RecordLedger ledger(writer);
	recording::ClockEvidence clock;
	clock.set_host_id(meta.host_id());
	clock.set_boot_id(meta.boot_id());
	clock.set_epoch(1);
	clock.set_source("ptp");
	clock.set_monotonic_ns(100000);
	clock.set_unix_ns(event.stamp().normalized_ns() - 10000000);
	clock.set_synchronized(true);
	clock.set_error_ns(10);
	ledger.append(recording::CLOCK_EVIDENCE, clock.SerializeAsString(), "sample", "clock");
	f::FactBatch batch;
	batch.set_batch_id("recorded-fact");
	*batch.add_events() = std::move(event);
	ledger.append(recording::FACT_BATCH, batch.SerializeAsString(), batch.batch_id(), "facts");
	if (mode != "record-no-ledger")
		ledger.seal(0, mode == "record-drop" ? 1 : 0);
	writer.finish();
}
