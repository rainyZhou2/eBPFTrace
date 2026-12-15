#include "cupti_codec.h"
#include "publisher.h"
#include "verbs_tracker.h"

#include <nccl/err.h>
#include <nccl/profiler.h>

#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>
#include <cassert>
#include <iostream>

extern "C" ncclProfiler_v5_t ncclProfiler_v5;

using namespace etrace::sdk;

int main() {
	const char* path = std::getenv("ETRACE_FACT_SOCKET");
	assert(path);
	sockaddr_un address{};
	address.sun_family = AF_UNIX;
	assert(std::strlen(path) < sizeof(address.sun_path));
	std::memcpy(address.sun_path, path, std::strlen(path) + 1);
	int fd = socket(AF_UNIX, SOCK_DGRAM, 0);
	assert(fd >= 0 && bind(fd, reinterpret_cast<sockaddr*>(&address), sizeof(address)) == 0);
	timeval timeout{1, 0};
	assert(setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)) == 0);
	auto receive = [&] {
		char payload[65536];
		auto bytes = recv(fd, payload, sizeof(payload), 0);
		assert(bytes > 0);
		std::cout.write(payload, bytes) << '\n';
		return Json::parse(payload, payload + bytes);
	};

	void* ctx = nullptr;
	int mask = 0;
	assert(ncclProfiler_v5.init(&ctx, 77, &mask, nullptr, 1, 2, 1, nullptr) == ncclSuccess);
	assert(ctx && (mask & ncclProfileColl));
	ncclProfilerEventDescr_v5_t call{};
	call.type = ncclProfileColl;
	call.rank = 1;
	call.coll.seqNumber = 0;
	call.coll.func = "AllReduce";
	call.coll.count = 1024;
	call.coll.datatype = "ncclFloat32";
	void* handle = nullptr;
	assert(ncclProfiler_v5.startEvent(ctx, &handle, &call) == ncclSuccess && handle);
	assert(ncclProfiler_v5.stopEvent(handle) == ncclSuccess);
	assert(ncclProfiler_v5.finalize(ctx) == ncclSuccess);
	auto arrival = receive();
	auto end = receive();
	assert(arrival["collective"]["phase"] == "HOST_ARRIVAL");
	assert(arrival["collective"]["rank"] == 1);
	assert(arrival["collective"]["members"] == Json::array({0, 1}));
	assert(arrival["collective"]["bytes"] == 4096);
	assert(arrival["collective"]["sequence_namespace"] == "nccl_v5:AllReduce");
	assert(arrival["collective"]["membership_epoch"] == 9);
	assert(end["collective"]["phase"] == "ENQUEUED");
	assert(end["id"]["sequence"] == 2);
	assert(end["id"]["source_instance"] == arrival["id"]["source_instance"]);

	assert(ncclProfiler_v5.init(&ctx, 80, &mask, nullptr, 1, 2, 0, nullptr) == ncclSuccess);
	call = {};
	call.type = ncclProfileP2p;
	call.rank = 0;
	call.p2p.func = "Send";
	call.p2p.peer = 1;
	call.p2p.datatype = "ncclInt32";
	call.p2p.count = 8;
	assert(ncclProfiler_v5.startEvent(ctx, &handle, &call) == ncclSuccess && handle);
	assert(ncclProfiler_v5.stopEvent(handle) == ncclSuccess);
	assert(ncclProfiler_v5.finalize(ctx) == ncclSuccess);
	auto send = receive();
	assert(send["collective"]["sequence_namespace"] == "nccl_v5:p2p:0:1");
	assert(send["collective"]["operation"]["direction"] == "send");
	assert(send["collective"]["group_uuid"] != arrival["collective"]["group_uuid"]);
	assert(receive()["collective"]["phase"] == "ENQUEUED");

	Publisher out("etrace-cupti");
	CuptiCodec codec;
	CUpti_ActivityAPI api{};
	api.kind = CUPTI_ACTIVITY_KIND_DRIVER;
	api.correlationId = 7;
	api.processId = getpid();
	api.threadId = gettid();
	api.start = 100;
	api.end = 103;
	KernelActivity kernel{};
	kernel.kind = CUPTI_ACTIVITY_KIND_CONCURRENT_KERNEL;
	kernel.correlationId = 7;
	kernel.streamId = 55;
	kernel.contextId = 1;
	kernel.start = 110;
	kernel.end = 180;
	auto submit = [&](auto& activity) {
		auto record = decode(&activity);
		assert(record);
		codec(out, *record);
		return receive();
	};
	CUpti_ActivityExternalCorrelation external{};
	external.kind = CUPTI_ACTIVITY_KIND_EXTERNAL_CORRELATION;
	external.externalKind = CUPTI_EXTERNAL_CORRELATION_KIND_CUSTOM2;
	external.externalId = 864;
	external.correlationId = 7;
	auto mapping = decode(&external);
	assert(mapping);
	codec(out, *mapping);
	auto a = submit(api);
	auto k = submit(kernel);
	assert(a["actor"]["kind"] == "thread");
	assert(k["activity"]["activity_kind"] == "cuda_kernel");
	assert(k["stamp"]["raw_ns"] == 110 && k["activity"]["end"]["raw_ns"] == 180);
	assert(a["resources"][0] == k["resources"][0]);
	assert(k["resources"].back()["kind"] == "cuda_external");
	assert(!k["activity"].contains("stream_sequence"));
	assert(!k["activity"].contains("launch_instance"));
	api.kind = CUPTI_ACTIVITY_KIND_RUNTIME;
	api.correlationId = 8;
	auto runtime = submit(api);
	assert(runtime["activity"]["activity_kind"] == "cuda_api");
	assert(runtime["actor"]["kind"] == "thread");
	kernel.graphId = 2;
	kernel.correlationId = 8;
	auto replay = submit(kernel);
	assert(runtime["resources"][0] == replay["resources"][0]);
	assert(replay["activity"]["launch_instance"] == 8);
	kernel.start = 0;
	assert(submit(kernel).contains("gap"));
	CUpti_ActivityCudaEvent2 record{};
	record.kind = CUPTI_ACTIVITY_KIND_CUDA_EVENT;
	record.contextId = 1;
	record.eventId = 8;
	record.cudaEventSyncId = 40;
	record.deviceTimestamp = 100;
	auto first = submit(record);
	record.cudaEventSyncId = 41;
	auto second = submit(record);
	CUpti_ActivitySynchronization2 wait{};
	wait.kind = CUPTI_ACTIVITY_KIND_SYNCHRONIZATION;
	wait.contextId = 1;
	wait.cudaEventId = 8;
	wait.cudaEventSyncId = 40;
	wait.type = CUPTI_ACTIVITY_SYNCHRONIZATION_TYPE_EVENT_SYNCHRONIZE;
	wait.start = 98;
	wait.end = 120;
	auto w = submit(wait);
	assert(first["resources"][0] != second["resources"][0]);
	assert(w["wait"]["prerequisites"][0] == first["resources"][0]);

	CUpti_ActivityUnifiedMemoryCounter3 fault{};
	fault.kind = CUPTI_ACTIVITY_KIND_UNIFIED_MEMORY_COUNTER;
	fault.counterKind = CUPTI_ACTIVITY_UNIFIED_MEMORY_COUNTER_KIND_GPU_PAGE_FAULT;
	fault.address = 4242424242;
	fault.start = 140;
	fault.end = 161;
	fault.processId = getpid();
	auto uvm = submit(fault);
	assert(uvm["activity"]["activity_kind"] == "cuda_uvm_gpu_fault");
	assert(uvm["activity"]["end"]["raw_ns"] == 161);
	assert(uvm.dump().find("4242424242") == std::string::npos);
	assert(!uvm.contains("device_stall") && !uvm["activity"].contains("stream_sequence"));
	fault.counterKind = CUPTI_ACTIVITY_UNIFIED_MEMORY_COUNTER_KIND_BYTES_TRANSFER_HTOD;
	assert(submit(fault)["activity"]["activity_kind"] == "cuda_uvm_migrate_htod");
	fault.counterKind = CUPTI_ACTIVITY_UNIFIED_MEMORY_COUNTER_KIND_CPU_PAGE_FAULT_COUNT;
	assert(!decode(&fault));

	Publisher network("etrace-rdma");
	VerbsTracker tracker(network, "mlx5_0", 1, 99, 2);
	assert(tracker.post(23, 100));
	auto post = receive();
	assert(post["rdma"]["outcome"] == "SATISFIED");
	assert(!tracker.complete(99, 88, true, 110));
	assert(!tracker.complete(77, 23, true, 111));
	assert(tracker.complete(99, 23, false, 112));
	auto completion = receive();
	assert(completion["rdma"]["outcome"] == "ERROR");
	assert(completion["resources"] == post["resources"]);
	assert(tracker.post(23, 120));
	assert(receive()["resources"] != post["resources"]);
	assert(!tracker.post(23, 121));
	assert(!tracker.complete(99, 23, true, 122));
	{
		AsyncPublisher<ActivityRecord, CuptiCodec> queue("etrace-cupti", 0);
		queue.push(*mapping);
		queue.finish();
		assert(queue.dropped() == 1);
		assert(receive()["gap"]["reason"] == "provider_records_dropped");
	}
	close(fd);
	assert(!network.send(Json{{"gap", {{"reason", "no_receiver"}}}}, 123));
	assert(network.dropped() >= 1);
}
