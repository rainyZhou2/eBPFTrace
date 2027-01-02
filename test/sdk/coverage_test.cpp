// SPDX-License-Identifier: Apache-2.0
#include "cupti_codec.h"
#include "cupti_memset.h"

#include <sys/socket.h>
#include <unistd.h>
#include <algorithm>
#include <array>
#include <cassert>
#include <cstring>
#include <fstream>
#include <span>
#include <stdexcept>

using namespace etrace::sdk;

namespace {
void check_activity_batches() {
	struct Target {
		size_t seen = 0;
		uint64_t lost = 0;
		void push_batch(std::span<const ActivityRecord> records) {
			assert(!lost && !records.empty() && records.size() <= 16);
			for (const auto& record : records) {
				assert(record.kind == CUPTI_ACTIVITY_KIND_MEMSET);
				++seen;
				assert(record.correlation == seen);
			}
		}
		void lose(uint64_t count) { lost += count; }
	};
	enum class End { complete, invalid, stalled, null_record };
	std::array<CUpti_ActivityMemset4, 33> entries{};
	for (size_t i = 0; i < entries.size(); ++i) {
		entries[i].kind = CUPTI_ACTIVITY_KIND_MEMSET;
		entries[i].correlationId = i + 1;
	}
	for (size_t length : {1, 15, 16, 17, 31, 32, 33}) {
		for (auto end : {End::complete, End::invalid, End::stalled, End::null_record}) {
			Target target;
			size_t cursor = 0;
			auto next = [&](CUpti_Activity** record) {
				assert(cursor <= length);
				assert(*record ==
				       (cursor ? reinterpret_cast<CUpti_Activity*>(&entries[cursor - 1]) : nullptr));
				if (cursor < length) {
					*record = reinterpret_cast<CUpti_Activity*>(&entries[cursor++]);
					return CUPTI_SUCCESS;
				}
				++cursor;
				if (end == End::null_record)
					*record = nullptr;
				if (end == End::invalid)
					return CUPTI_ERROR_INVALID_KIND;
				return end == End::complete ? CUPTI_ERROR_MAX_LIMIT_REACHED : CUPTI_SUCCESS;
			};
			drain_activities(target, length * sizeof(entries[0]), next);
			assert(target.seen == length && target.lost == (end != End::complete));
		}
	}
	Target target;
	size_t calls = 0;
	auto cycle = [&](CUpti_Activity** record) {
		assert(calls < 3);
		*record = reinterpret_cast<CUpti_Activity*>(&entries[calls++ % 2]);
		return CUPTI_SUCCESS;
	};
	drain_activities(target, 0, cycle);
	assert(!calls && !target.seen && !target.lost);
	drain_activities(target, 2 * sizeof(CUpti_ActivityKind), cycle);
	assert(calls == 3 && target.seen == 2 && target.lost == 1);
}

void check_memset_callbacks() {
	assert(memset_callbacks().size() == 16);
	for (const auto& entry : memset_callbacks())
		assert(find_memset(entry.domain, entry.id) == &entry);
	assert(!find_memset(CUPTI_CB_DOMAIN_DRIVER_API, CUPTI_DRIVER_TRACE_CBID_cuLaunchKernel));
	assert(!find_memset(CUPTI_CB_DOMAIN_RUNTIME_API, CUPTI_RUNTIME_TRACE_CBID_cudaMemcpy_v3020));
	auto* runtime = find_memset(CUPTI_CB_DOMAIN_RUNTIME_API, CUPTI_RUNTIME_TRACE_CBID_cudaMemsetAsync_ptsz_v7000);
	auto* driver = find_memset(CUPTI_CB_DOMAIN_DRIVER_API, CUPTI_DRIVER_TRACE_CBID_cuMemsetD16Async);
	auto* sync = find_memset(CUPTI_CB_DOMAIN_DRIVER_API, CUPTI_DRIVER_TRACE_CBID_cuMemsetD32_v2_ptds);
	assert(runtime && runtime->per_thread && driver && !driver->per_thread && sync && sync->per_thread);
	cudaMemsetAsync_ptsz_v7000_params args{};
	args.stream = cudaStreamPerThread;
	cuMemsetD16Async_params params{};
	params.hStream = CU_STREAM_LEGACY;
	assert(runtime->stream(&args) == CU_STREAM_PER_THREAD);
	assert(driver->stream(&params) == CU_STREAM_LEGACY);
	assert(!sync->stream(nullptr));
}
void reject_recovered_stream_without_open(const std::string& socket_path, const std::string& receipt,
                                          const std::string& part, const std::string& card) {
	std::ofstream(socket_path + ".capabilities")
	        << R"({"contract_revision":1,"payload_tags":[32],"stream_receipts":1})";
	assert(!unlink(receipt.c_str()));
	assert(!unlink(socket_path.c_str()));
	Publisher writer("etrace-cupti");
	CuptiCoverage coverage;
	coverage.open(writer, 1);
	coverage.device(writer, 0, part, card);
	coverage.context(writer, 0, 22);
	const auto fd = socket(AF_UNIX, SOCK_DGRAM | SOCK_CLOEXEC, 0);
	sockaddr_un addr{};
	addr.sun_family = AF_UNIX;
	assert(socket_path.size() < sizeof(addr.sun_path));
	std::memcpy(addr.sun_path, socket_path.c_str(), socket_path.size() + 1);
	assert(fd >= 0 && !bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)));
	coverage.send(writer, 0, 22, {{"activity", {{"activity_kind", "cuda_kernel"}, {"end", writer.stamp(10)}}}}, 8);
	coverage.synchronized(22, 11, 1);
	coverage.finish(writer, 0, false);
	assert(!writer.dropped() && !writer.gaps());
	std::ifstream stream(receipt);
	assert(Json::parse(stream).at("receipts").empty());
	std::ifstream heartbeat(receipt + ".heartbeat");
	assert(Json::parse(heartbeat).at("devices").at(0).at("invalidated") == true);
	close(fd);
}
}  // namespace

int main() {
	check_activity_batches();
	check_memset_callbacks();
	const std::string socket_path(std::getenv("ETRACE_FACT_SOCKET"));
	const std::string config = socket_path + ".gpu";
	const std::string receipt = socket_path + ".receipt";
	const std::string part(32, '2');
	const std::string card(32, '1');
	std::ofstream(socket_path + ".capabilities") << R"({"contract_revision":1,"payload_tags":[32]})";
	Json policy = {{"job_id", "job"},
	               {"host_id", "node"},
	               {"devices", Json::array({{{"uuid", part},
	                                         {"physical_uuid", card},
	                                         {"generation", 3},
	                                         {"physical_generation", 9},
	                                         {"source", "dedicated"},
	                                         {"epoch", 4}}})}};
	std::ofstream(config) << policy.dump();
	assert(!setenv("ETRACE_DEVICE_MAP_FILE", config.c_str(), 1));
	assert(!setenv("ETRACE_COVERAGE_RECEIPT", receipt.c_str(), 1));
	sockaddr_un address{};
	address.sun_family = AF_UNIX;
	assert(socket_path.size() < sizeof(address.sun_path));
	std::memcpy(address.sun_path, socket_path.c_str(), socket_path.size() + 1);
	const int fd = socket(AF_UNIX, SOCK_DGRAM, 0);
	assert(fd >= 0 && !bind(fd, reinterpret_cast<sockaddr*>(&address), sizeof(address)));
	Publisher out("etrace-cupti");
	CuptiCodec codec;
	CUpti_ActivityDevice5 device{};
	device.kind = CUPTI_ACTIVITY_KIND_DEVICE;
	device.isMigEnabled = 1;
	std::memset(device.uuid.bytes, 0x11, 16);
	std::memset(device.migUuid.bytes, 0x22, 16);
	CUpti_ActivityMemset4 set{};
	set.kind = CUPTI_ACTIVITY_KIND_MEMSET;
	set.contextId = 22;
	set.start = 25;
	set.end = 35;
	assert(decode(&set).has_value());
	codec(out, *decode(&device));
	ActivityRecord start{};
	start.coverage_opened = true;
	start.start = 1;
	codec(out, start);
	CUpti_ActivityContext3 context{};
	context.kind = CUPTI_ACTIVITY_KIND_CONTEXT;
	context.contextId = 22;
	assert(decode(&context));
	codec(out, *decode(&context));
	const auto pulse = receipt + ".heartbeat";
	codec.heartbeat(out, 0);
	auto read = [&] {
		char bytes[65536];
		const auto n = recv(fd, bytes, sizeof(bytes), MSG_DONTWAIT);
		assert(n > 0);
		return Json::parse(bytes, bytes + n);
	};
	auto first = read().at("activity").at("coverage_heartbeat");
	assert(first.at("source") == "dedicated" && first.at("last_seq") == 0);
	{
		std::ifstream idle(pulse);
		auto status = Json::parse(idle);
		assert(status.at("state") == "OPEN" && !status.contains("receipts"));
		assert(status.at("devices").at(0).at("last_seq") == 0);
		assert(status.at("devices").at(0).at("watermark_ns") == 0);
	}
	codec(out, *decode(&set));
	ActivityRecord progress{};
	progress.progress = true;
	progress.context = 22;
	progress.start = 50;
	progress.end = 60;
	codec(out, progress);
	CUpti_ActivitySynchronization2 sync{};
	sync.kind = CUPTI_ACTIVITY_KIND_SYNCHRONIZATION;
	sync.type = CUPTI_ACTIVITY_SYNCHRONIZATION_TYPE_CONTEXT_SYNCHRONIZE;
	sync.contextId = 22;
	sync.start = 80;
	sync.end = 101;
	codec(out, *decode(&sync));
	Json captured = Json::array();
	for (unsigned seq = 1; seq <= 3; ++seq) {
		char bytes[65536];
		const auto n = recv(fd, bytes, sizeof(bytes), MSG_DONTWAIT);
		assert(n > 0);
		const auto e = Json::parse(bytes, bytes + n);
		captured.push_back(e);
		if (seq == 3) {
			assert(e["activity"]["activity_kind"] == "cuda_sync");
			assert(e["resources"].back()["kind"] == "cuda_context");
			continue;
		}
		assert(std::ranges::any_of(e["resources"],
		                           [](const auto& r) { return r.at("kind") == "cuda_context"; }));
		assert(e["id"]["source_instance"] == "dedicated" && e["id"]["sequence"] == seq);
		assert(e["activity"]["activity_kind"] == (seq == 1 ? "cuda_memset" : "communication_progress"));
		const auto& resources = e["resources"];
		assert(resources.at(resources.size() - 2) == identity("gpu_partition", part, 3, "node"));
		assert(resources.back() == identity("gpu", card, 9, "node"));
	}
	codec.heartbeat(out, 0);
	auto second_pulse = read().at("activity").at("coverage_heartbeat");
	assert(second_pulse.at("event_count") == 2 && second_pulse.at("watermark").at("raw_ns") == 101);
	{
		std::ifstream active(pulse);
		auto device = Json::parse(active).at("devices").at(0);
		assert(device.at("watermark_ns") == 101 && device.at("last_seq") == 2 && device.at("dropped") == 0);
	}
	codec.finish(out, 0);
	auto terminal = read().at("activity").at("coverage_heartbeat");
	assert(terminal.at("last_seq") == 2 && terminal.at("watermark").at("raw_ns") == 101);
	std::ifstream stream(receipt);
	auto registration = Json::parse(stream).at("receipts").at(0);
	assert(registration["source"] == "dedicated" && registration["epoch"] == 4);
	assert(registration["records"] == Json::array({{"cuda_memset", 25, 35}, {"communication_progress", 50, 60}}));
	assert(registration["last_seq"] == 2 && registration["dropped"] == 0);
	assert(registration["watermark"]["raw_ns"] == 101);
	assert(registration["physical_device"] == identity("gpu", card, 9, "node"));
	assert(registration["device"] == identity("gpu_partition", part, 3, "node"));
	assert(registration["sync_contexts"][0]["event"] == captured.back()["id"]);
	std::ofstream(socket_path + ".captured") << captured.dump();
	for (const auto* value : {receipt.c_str(), ""}) {
		assert(!setenv("ETRACE_COVERAGE_RECEIPT", value, 1));
		bool rejected_timing = false;
		try {
			CuptiCodec invalid(nullptr, CuptiMode::timing_v1);
		} catch (const std::invalid_argument&) {
			rejected_timing = true;
		}
		assert(rejected_timing);
	}
	assert(!unsetenv("ETRACE_COVERAGE_RECEIPT"));
	{
		auto order = std::make_shared<StreamOrderTracker>();
		CuptiCodec tracked(order);
		tracked(out, *decode(&device));
		tracked(out, *decode(&context));
		auto fill = set;
		fill.streamId = 3;
		for (uint32_t index = 1; index <= 3; ++index) {
			fill.correlationId = index;
			order->on_enqueue_enter(index, fill.contextId, fill.streamId, false);
			order->on_enqueue_exit(index, index != 2, fill.contextId, fill.streamId, false);
			if (index == 2)
				continue;
			tracked(out, *decode(&fill));
			const auto activity = read().at("activity");
			assert(activity.at("activity_kind") == "cuda_memset");
			assert(activity.at("stream_sequence") == (index == 1 ? 1 : 2));
			assert(activity.at("predecessors_complete") == true);
		}
	}
	{
		CuptiCoverage coverage;
		coverage.device(out, 0, part, card);
		Publisher alternate("etrace-cupti", false, "second");
		Publisher remote("etrace-cupti", PublisherEndpoint{socket_path, "remote", "job", 1000, false}, false,
		                 "second");
		auto check_context = [&](Publisher& source, uint32_t context) {
			coverage.send(source, 0, context, Json::object(), 103);
			const auto event = read();
			const auto& resources = event.at("resources");
			assert(resources.size() == (context ? 3 : 2));
			if (context)
				assert(resources.front() == identity("cuda_context",
				                                     source.instance() + ":" + std::to_string(context),
				                                     1, source.host()));
		};
		check_context(out, 22);
		check_context(out, 22);
		check_context(out, 23);
		check_context(alternate, 23);
		check_context(remote, 23);
		check_context(out, 0);
		check_context(out, 22);
	}
	Publisher timer("etrace-cupti");
	CuptiCodec timing(nullptr, CuptiMode::timing_v1);
	assert(!timing.heartbeats());
	timing(timer, *decode(&set));
	assert(read().at("gap").at("reason") == "cupti_unmapped_device");
	assert(read().at("activity").at("activity_kind") == "cuda_memset");
	timing(timer, *decode(&device));
	timing(timer, *decode(&context));
	for (auto kind : {CUPTI_ACTIVITY_KIND_MEMSET, CUPTI_ACTIVITY_KIND_MEMCPY, CUPTI_ACTIVITY_KIND_MEMCPY2,
	                  CUPTI_ACTIVITY_KIND_CONCURRENT_KERNEL}) {
		auto row = *decode(&set);
		row.kind = kind;
		row.correlation = 42;
		row.graph = 7;
		row.stream = 5;
		row.copy_kind = CUPTI_ACTIVITY_MEMCPY_KIND_HTOD;
		row.copy_bytes = 4096;
		timing(timer, row);
		const auto event = read();
		const auto& activity = event.at("activity");
		assert(event.at("actor").at("kind") == "cuda_timing_stream" && event.at("actor").at("partial") == true);
		assert(activity.at("correlation_id") == 42 && !activity.contains("stream_sequence") &&
		       !activity.contains("predecessors_complete") && !activity.contains("launch_instance"));
		const auto& ids = event.at("resources");
		auto has = [&](const Json& id) { return std::ranges::find(ids, id) != ids.end(); };
		assert(has(identity("gpu_partition", part, 3, "node")) && has(identity("gpu", card, 9, "node")));
		assert(has(identity("cuda_capture_mode", "timing_v1", 1, "node")));
		assert(std::ranges::none_of(ids, [](const Json& id) {
			return id.at("kind") == "cuda_command" || id.at("kind") == "cuda_stream" ||
			       id.at("kind") == "cuda_external";
		}));
		if (kind == CUPTI_ACTIVITY_KIND_MEMCPY || kind == CUPTI_ACTIVITY_KIND_MEMCPY2) {
			assert(activity.at("activity_kind") == "cuda_memcpy");
			assert(has(identity("cuda_memcpy_bytes", "4096", 1, "node")));
			const char* direction = kind == CUPTI_ACTIVITY_KIND_MEMCPY2 ? "P2P" : "H2D";
			assert(has(identity("cuda_memcpy_kind", direction, 1, "node")));
		} else {
			assert(activity.at("activity_kind") ==
			       (kind == CUPTI_ACTIVITY_KIND_MEMSET ? "cuda_memset" : "cuda_kernel"));
		}
	}
	timing(timer, *decode(&sync));
	assert(read().at("gap").at("reason") == "cupti_unexpected_timing_activity");
	timing.finish(timer, 0);
	assert(!setenv("ETRACE_COVERAGE_RECEIPT", receipt.c_str(), 1));
	CuptiCodec polls;
	auto query = [&](CUpti_ActivityKind kind, uint32_t cbid, uint32_t status) {
		CUpti_ActivityAPI call{};
		call.kind = kind;
		call.cbid = cbid;
		call.correlationId = 48;
		call.start = 110;
		call.end = 112;
		call.returnValue = status;
		polls(out, *decode(&call));
		auto record = read();
		const auto& resources = record.at("resources");
		const auto activity = record.at("activity").at("activity_kind").get<std::string>();
		if (activity == "cuda_api_error") {
			const std::string domain = kind == CUPTI_ACTIVITY_KIND_DRIVER ? "driver:" : "runtime:";
			const auto value = domain + std::to_string(cbid) + ":" + std::to_string(status);
			assert(resources.size() == 2 && resources.front().at("kind") == "cuda_command");
			assert(resources.back() == identity("cuda_api_result", value, 1, "node"));
		} else {
			assert(resources.empty());
		}
		return activity;
	};
	assert(query(CUPTI_ACTIVITY_KIND_RUNTIME, CUPTI_RUNTIME_TRACE_CBID_cudaEventQuery_v3020,
	             CUDA_ERROR_NOT_READY) == "cuda_api");
	assert(query(CUPTI_ACTIVITY_KIND_DRIVER, CUPTI_DRIVER_TRACE_CBID_cuStreamQuery_ptsz, CUDA_ERROR_NOT_READY) ==
	       "cuda_api");
	assert(query(CUPTI_ACTIVITY_KIND_DRIVER, CUPTI_DRIVER_TRACE_CBID_cuEventQuery, CUDA_ERROR_INVALID_HANDLE) ==
	       "cuda_api_error");
	assert(query(CUPTI_ACTIVITY_KIND_RUNTIME, CUPTI_RUNTIME_TRACE_CBID_cudaEventSynchronize_v3020,
	             CUDA_ERROR_NOT_READY) == "cuda_api_error");
	const std::string second = socket_path + ".incomplete";
	assert(!setenv("ETRACE_COVERAGE_RECEIPT", second.c_str(), 1));
	CuptiCodec incomplete;
	incomplete(out, start);
	incomplete(out, *decode(&device));
	incomplete(out, *decode(&context));
	sync.returnValue = 1;
	incomplete(out, *decode(&sync));
	incomplete.finish(out, 0);
	std::ifstream failure(second);
	assert(Json::parse(failure).at("receipts").empty());
	const std::string stale = socket_path + ".stale";
	assert(!setenv("ETRACE_COVERAGE_RECEIPT", stale.c_str(), 1));
	CuptiCodec reset;
	reset(out, start);
	reset(out, *decode(&device));
	reset(out, *decode(&context));
	sync.returnValue = 0;
	reset(out, *decode(&sync));
	CUpti_ActivityAPI api{};
	api.kind = CUPTI_ACTIVITY_KIND_RUNTIME;
	api.cbid = CUPTI_RUNTIME_TRACE_CBID_cudaDeviceReset_v3020;
	api.start = 110;
	api.end = 115;
	reset(out, *decode(&api));
	reset.finish(out, 0);
	std::ifstream expired(stale);
	assert(Json::parse(expired).at("receipts").empty());
	assert(out.gaps() > 0);
	reject_recovered_stream_without_open(socket_path, stale, part, card);
	assert(!setenv("ETRACE_COVERAGE_CAPABILITIES_FILE", "/missing", 1));
	CuptiCodec old;
	old(out, start);
	const auto rejected = out.gaps();
	assert(rejected >= 2);
	uint32_t retired_tid = 0;
	std::jthread thread([&] {
		retired_tid = gettid();
		assert(out.thread(getpid(), retired_tid).at("partial") == false);
	});
	thread.join();
	const auto path = "/proc/self/task/" + std::to_string(retired_tid);
	for (int retry = 0; retry < 100 && !access(path.c_str(), F_OK); ++retry)
		std::this_thread::sleep_for(std::chrono::milliseconds(1));
	assert(access(path.c_str(), F_OK) == -1);
	assert(out.thread(getpid(), retired_tid).at("partial") == true);
	close(fd);
}
