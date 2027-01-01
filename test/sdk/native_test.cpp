#include "cupti_codec.h"
#include "publisher.h"
#include "verbs_tracker.h"

#include <nccl/err.h>
#include <nccl/profiler.h>

#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>
#include <algorithm>
#include <cassert>
#include <fstream>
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

	// Full hierarchy: GroupApi -> CollApi -> Coll -> KernelCh + ProxyOp + ProxyStep
	// aggregates multiple steps per neighbor into one TRANSFER and closes DEVICE_COMPLETE.
	assert(ncclProfiler_v5.init(&ctx, 81, &mask, nullptr, 2, 4, 1, nullptr) == ncclSuccess);
	assert((mask & ncclProfileProxyStep) && (mask & ncclProfileKernelCh) && (mask & ncclProfileCollApi));
	void *grp_api = nullptr, *coll_api = nullptr, *coll_h = nullptr, *kch_h = nullptr;
	void *send_op = nullptr, *recv_op = nullptr, *step_h = nullptr;
	ncclProfilerEventDescr_v5_t d{};
	d.type = ncclProfileGroupApi;
	assert(ncclProfiler_v5.startEvent(ctx, &grp_api, &d) == ncclSuccess && grp_api);
	d = {};
	d.type = ncclProfileCollApi;
	d.parentObj = grp_api;
	d.collApi.func = "AllReduce";
	d.collApi.count = 256;
	d.collApi.datatype = "ncclFloat32";
	assert(ncclProfiler_v5.startEvent(ctx, &coll_api, &d) == ncclSuccess && coll_api);
	d = {};
	d.type = ncclProfileColl;
	d.parentObj = coll_api;
	d.rank = 1;
	d.coll.seqNumber = 3;
	d.coll.func = "AllReduce";
	d.coll.count = 256;
	d.coll.datatype = "ncclFloat32";
	assert(ncclProfiler_v5.startEvent(ctx, &coll_h, &d) == ncclSuccess && coll_h);
	d = {};
	d.type = ncclProfileKernelCh;
	d.parentObj = coll_h;
	d.kernelCh.channelId = 0;
	assert(ncclProfiler_v5.startEvent(ctx, &kch_h, &d) == ncclSuccess && kch_h);
	d = {};
	d.type = ncclProfileProxyOp;
	d.parentObj = coll_h;
	d.rank = 1;
	d.proxyOp.pid = getpid();
	d.proxyOp.channelId = 0;
	d.proxyOp.peer = 2;
	d.proxyOp.nSteps = 4;
	d.proxyOp.isSend = 1;
	assert(ncclProfiler_v5.startEvent(ctx, &send_op, &d) == ncclSuccess && send_op);
	d.proxyOp.peer = 0;
	d.proxyOp.isSend = 0;
	assert(ncclProfiler_v5.startEvent(ctx, &recv_op, &d) == ncclSuccess && recv_op);
	// Host enqueue completes before background proxy steps and kernel channel complete.
	assert(ncclProfiler_v5.stopEvent(coll_h) == ncclSuccess);
	assert(ncclProfiler_v5.stopEvent(coll_api) == ncclSuccess);
	assert(ncclProfiler_v5.stopEvent(grp_api) == ncclSuccess);
	for (int s = 0; s < 4; ++s) {
		ncclProfilerEventDescr_v5_t sd{};
		sd.type = ncclProfileProxyStep;
		sd.parentObj = send_op;
		sd.proxyStep.step = s;
		assert(ncclProfiler_v5.startEvent(ctx, &step_h, &sd) == ncclSuccess && step_h);
		ncclProfilerEventStateArgs_v5_t sa{};
		sa.proxyStep.transSize = 256;
		assert(ncclProfiler_v5.recordEventState(step_h, ncclProfilerProxyStepSendWait, &sa) == ncclSuccess);
		assert(ncclProfiler_v5.stopEvent(step_h) == ncclSuccess);

		sd.parentObj = recv_op;
		assert(ncclProfiler_v5.startEvent(ctx, &step_h, &sd) == ncclSuccess && step_h);
		assert(ncclProfiler_v5.recordEventState(step_h, ncclProfilerProxyStepRecvWait, nullptr) == ncclSuccess);
		assert(ncclProfiler_v5.recordEventState(step_h, ncclProfilerProxyStepRecvFlushWait, &sa) ==
		       ncclSuccess);
		assert(ncclProfiler_v5.stopEvent(step_h) == ncclSuccess);
	}
	assert(ncclProfiler_v5.stopEvent(send_op) == ncclSuccess);
	assert(ncclProfiler_v5.stopEvent(recv_op) == ncclSuccess);
	assert(ncclProfiler_v5.recordEventState(kch_h, ncclProfilerKernelChStop, nullptr) == ncclSuccess);
	assert(ncclProfiler_v5.stopEvent(kch_h) == ncclSuccess);

	// CE fallback: CollApi without Coll child still emits HOST_ARRIVAL + ENQUEUED.
	d = {};
	d.type = ncclProfileCollApi;
	d.collApi.func = "Broadcast";
	d.collApi.count = 64;
	d.collApi.datatype = "ncclFloat16";
	d.collApi.root = 0;
	assert(ncclProfiler_v5.startEvent(ctx, &coll_api, &d) == ncclSuccess && coll_api);
	assert(ncclProfiler_v5.stopEvent(coll_api) == ncclSuccess);

	// Real NCCL 2.27+ ordering: CollApi stops before ncclGroupEnd starts Coll,
	// and Coll stops on host before proxy thread starts KernelCh and ProxyOp.
	d = {};
	d.type = ncclProfileGroupApi;
	assert(ncclProfiler_v5.startEvent(ctx, &grp_api, &d) == ncclSuccess && grp_api);
	d = {};
	d.type = ncclProfileCollApi;
	d.parentObj = grp_api;
	d.collApi.func = "Broadcast";
	d.collApi.count = 128;
	d.collApi.datatype = "ncclFloat32";
	assert(ncclProfiler_v5.startEvent(ctx, &coll_api, &d) == ncclSuccess && coll_api);
	assert(ncclProfiler_v5.stopEvent(coll_api) == ncclSuccess);
	d = {};
	d.type = ncclProfileColl;
	d.parentObj = coll_api;
	d.rank = 1;
	d.coll.seqNumber = 4;
	d.coll.func = "Broadcast";
	d.coll.count = 128;
	d.coll.datatype = "ncclFloat32";
	d.coll.nChannels = 1;
	assert(ncclProfiler_v5.startEvent(ctx, &coll_h, &d) == ncclSuccess && coll_h);
	assert(ncclProfiler_v5.stopEvent(coll_h) == ncclSuccess);
	assert(ncclProfiler_v5.stopEvent(grp_api) == ncclSuccess);
	d = {};
	d.type = ncclProfileKernelCh;
	d.parentObj = coll_h;
	d.kernelCh.channelId = 0;
	assert(ncclProfiler_v5.startEvent(ctx, &kch_h, &d) == ncclSuccess && kch_h);
	assert(ncclProfiler_v5.recordEventState(kch_h, ncclProfilerKernelChStop, nullptr) == ncclSuccess);
	assert(ncclProfiler_v5.stopEvent(kch_h) == ncclSuccess);
	assert(ncclProfiler_v5.finalize(ctx) == ncclSuccess);

	auto h_arr = receive();
	auto h_enq = receive();
	auto h_rdy = receive();
	auto h_xfr = receive();
	auto h_cmp = receive();
	auto ce_arr = receive();
	auto ce_enq = receive();
	auto async_arr = receive();
	auto async_enq = receive();
	auto async_rdy = receive();
	auto async_cmp = receive();
	assert(h_arr["collective"]["phase"] == "HOST_ARRIVAL" && h_arr["point_predecessors_complete"] == true);
	assert(h_enq["collective"]["phase"] == "ENQUEUED");
	assert(h_rdy["collective"]["phase"] == "DEVICE_READY" && h_rdy["resources"].size() == 2 &&
	       h_rdy["resources"][1]["kind"] == "collective_transfer");
	assert(h_xfr["collective"]["phase"] == "TRANSFER" && h_xfr["resources"].size() == 2 &&
	       h_xfr["resources"][1]["kind"] == "collective_transfer");
	assert(h_cmp["collective"]["phase"] == "DEVICE_COMPLETE" && h_cmp["collective"]["outcome"] == "SATISFIED");
	assert(ce_arr["collective"]["sequence_namespace"] == "nccl_v5_api:Broadcast" &&
	       ce_arr["collective"]["operation"]["root"] == 0);
	assert(ce_enq["collective"]["phase"] == "ENQUEUED");
	assert(async_arr["collective"]["sequence_namespace"] == "nccl_v5:Broadcast" &&
	       async_arr["collective"]["phase"] == "HOST_ARRIVAL");
	assert(async_enq["collective"]["phase"] == "ENQUEUED");
	assert(async_rdy["collective"]["phase"] == "DEVICE_READY");
	assert(async_cmp["collective"]["phase"] == "DEVICE_COMPLETE" &&
	       async_cmp["collective"]["outcome"] == "SATISFIED");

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

	// Synchronous StreamOrderTracker assigns contiguous stream_sequence, deduplicates
	// Runtime+Driver correlationIds, marks cuda_stream_drained after context sync,
	// ignores graph capture nodes, and increments generation on stream destroy.
	{
		auto stream_tracker = std::make_shared<StreamOrderTracker>();
		CuptiCodec tracked_codec(stream_tracker);
		auto submit_tracked = [&](auto& activity) {
			auto rec = decode(&activity);
			assert(rec);
			tracked_codec(out, *rec);
			return receive();
		};
		stream_tracker->on_enqueue_enter(101, 1, 7, false);
		stream_tracker->on_enqueue_enter(101, 1, 7, false);  // inner Driver callback with same correlationId
		auto scope = stream_tracker->begin_observation();
		stream_tracker->on_enqueue_exit(101, true, 1, 7, false);
		auto observed = stream_tracker->end_observation(scope);
		assert(observed && observed->context == 1 && observed->stream == 7 && observed->generation == 1);
		api.kind = CUPTI_ACTIVITY_KIND_RUNTIME;
		api.correlationId = 101;
		api.start = 200;
		api.end = 205;
		auto t_api1 = submit_tracked(api);
		assert(t_api1["activity"]["predecessors_complete"] == true);
		// Duplicate Driver API activity for correlationId 101 must be suppressed.
		api.kind = CUPTI_ACTIVITY_KIND_DRIVER;
		tracked_codec(out, *decode(&api));

		kernel = {};
		kernel.kind = CUPTI_ACTIVITY_KIND_CONCURRENT_KERNEL;
		kernel.correlationId = 101;
		kernel.contextId = 1;
		kernel.streamId = 7;
		kernel.start = 210;
		kernel.end = 250;
		auto t_k1 = submit_tracked(kernel);
		assert(t_k1["activity"]["stream_sequence"] == 1 && t_k1["activity"]["predecessors_complete"] == true);

		// Failed launch rolls back sequence without leaving a hole; context sync proves stream drained.
		scope = stream_tracker->begin_observation();
		stream_tracker->on_enqueue_enter(102, 1, 7, false);
		stream_tracker->on_enqueue_exit(102, false, 1, 7, false);
		assert(!stream_tracker->end_observation(scope));
		stream_tracker->finish_sync(stream_tracker->begin_sync(1), true, 1);
		scope = stream_tracker->begin_observation();
		stream_tracker->on_enqueue_enter(103, 1, 7, false);
		stream_tracker->on_enqueue_exit(103, true, 1, 7, false);
		api.correlationId = 103;
		api.start = 260;
		api.end = 262;
		(void)submit_tracked(api);
		kernel.correlationId = 103;
		kernel.start = 263;
		kernel.end = 290;
		auto t_k2 = submit_tracked(kernel);
		assert(t_k2["activity"]["stream_sequence"] == 2);
		bool has_drained = false;
		for (const auto& res : t_k2["resources"]) {
			if (res["kind"] == "cuda_stream_drained")
				has_drained = true;
		}
		assert(has_drained);

		const uint64_t destroyed_gen = stream_tracker->on_stream_destroy(1, 7);
		assert(!stream_tracker->end_observation(scope));
		assert(destroyed_gen == 1);
		ActivityRecord destroy_rec{};
		destroy_rec.start = destroy_rec.end = 300;
		destroy_rec.context = 1;
		destroy_rec.stream = 7;
		destroy_rec.stream_generation = destroyed_gen;
		destroy_rec.stream_destroyed = true;
		tracked_codec(out, destroy_rec);
		auto destroy_fact = receive();
		assert(destroy_fact["lifecycle"]["action"] == "DESTROY" &&
		       destroy_fact["lifecycle"]["resource"]["generation"] == 1);

		// Cross-stream EventRecord (including untimed deviceTimestamp == 0 deferred until kernel
		// completion) -> StreamWaitEvent (CUDA_EVENT_GATE) -> NCCL collective kernel (CUSTOM1).
		scope = stream_tracker->begin_observation();
		stream_tracker->on_enqueue_enter(201, 1, 9, false);
		stream_tracker->on_enqueue_exit(201, true, 1, 9, false);
		stream_tracker->on_marker_enter(202, 1, 9);
		stream_tracker->on_marker_exit(202, true, 1, 9);
		stream_tracker->on_marker_enter(203, 1, 10);
		stream_tracker->on_marker_exit(203, true, 1, 10);
		const uint64_t nccl_tok = 9001;
		stream_tracker->register_nccl_scope(77, &nccl_tok, 1);
		const auto nested = stream_tracker->begin_observation();
		stream_tracker->on_enqueue_enter(204, 1, 10, false);
		stream_tracker->on_enqueue_exit(204, true, 1, 10, false);
		assert(stream_tracker->end_observation(nested)->stream == 10);
		assert(!stream_tracker->end_observation(scope));

		CUpti_ActivityExternalCorrelation nccl_ext{};
		nccl_ext.kind = CUPTI_ACTIVITY_KIND_EXTERNAL_CORRELATION;
		nccl_ext.externalKind = CUPTI_EXTERNAL_CORRELATION_KIND_CUSTOM1;
		nccl_ext.externalId = 77;
		// Lazy NCCL connection setup submits memory operations in the same scope as the kernel.
		nccl_ext.correlationId = 191;
		tracked_codec(out, *decode(&nccl_ext));
		CUpti_ActivityMemcpy6 setup{};
		setup.kind = CUPTI_ACTIVITY_KIND_MEMCPY;
		setup.contextId = 1;
		setup.streamId = 11;
		setup.correlationId = nccl_ext.correlationId;
		setup.copyKind = CUPTI_ACTIVITY_MEMCPY_KIND_HTOD;
		setup.bytes = 1ULL << 33;
		setup.start = 300;
		setup.end = 302;
		const auto copy = submit_tracked(setup);
		const auto token = identity("cuda_external", std::to_string(nccl_tok), 1, "node");
		assert(copy.at("activity").at("activity_kind") == "cuda_memcpy");
		const auto& resources = copy.at("resources");
		assert(std::ranges::find(resources, token) == resources.end());
		assert(std::ranges::find(resources, identity("cuda_memcpy_kind", "H2D", 1, "node")) != resources.end());
		assert(std::ranges::find(resources, identity("cuda_memcpy_bytes", "8589934592", 1, "node")) !=
		       resources.end());
		nccl_ext.correlationId = 204;
		tracked_codec(out, *decode(&nccl_ext));

		// Untimed CUDA_EVENT arrives before kernel 201 finishes -> deferred without gap.
		CUpti_ActivityCudaEvent2 untimed_ev{};
		untimed_ev.kind = CUPTI_ACTIVITY_KIND_CUDA_EVENT;
		untimed_ev.contextId = 1;
		untimed_ev.streamId = 9;
		untimed_ev.eventId = 55;
		untimed_ev.cudaEventSyncId = 3;
		untimed_ev.correlationId = 202;
		untimed_ev.deviceTimestamp = 0;
		tracked_codec(out, *decode(&untimed_ev));

		api.kind = CUPTI_ACTIVITY_KIND_RUNTIME;
		api.correlationId = 201;
		api.start = 310;
		api.end = 312;
		(void)submit_tracked(api);
		kernel = {};
		kernel.kind = CUPTI_ACTIVITY_KIND_CONCURRENT_KERNEL;
		kernel.correlationId = 201;
		kernel.contextId = 1;
		kernel.streamId = 9;
		kernel.start = 315;
		kernel.end = 380;
		auto prod_k = submit_tracked(kernel);
		auto ev_complete = receive();
		assert(prod_k["activity"]["stream_sequence"] == 1);
		assert(ev_complete["synchronization"]["action"] == "CUDA_EVENT_COMPLETE" &&
		       ev_complete["synchronization"]["stream_prefix"] == 1 && ev_complete["stamp"]["raw_ns"] == 380 &&
		       ev_complete["point_predecessors_complete"] == true);

		CUpti_ActivitySynchronization2 swait{};
		swait.kind = CUPTI_ACTIVITY_KIND_SYNCHRONIZATION;
		swait.type = CUPTI_ACTIVITY_SYNCHRONIZATION_TYPE_STREAM_WAIT_EVENT;
		swait.contextId = 1;
		swait.streamId = 10;
		swait.cudaEventId = 55;
		swait.cudaEventSyncId = 3;
		swait.correlationId = 203;
		swait.start = 320;
		swait.end = 381;
		auto gate_fact = submit_tracked(swait);
		assert(gate_fact["synchronization"]["action"] == "CUDA_EVENT_GATE" &&
		       gate_fact["synchronization"]["stream_prefix"] == 0 &&
		       gate_fact["resources"][0] == ev_complete["resources"][0]);

		api.correlationId = 204;
		api.start = 322;
		api.end = 324;
		(void)submit_tracked(api);
		kernel.correlationId = 204;
		kernel.streamId = 10;
		kernel.start = 382;
		kernel.end = 420;
		auto nccl_k = submit_tracked(kernel);
		assert(nccl_k["activity"]["activity_kind"] == "cuda_nccl_kernel" &&
		       nccl_k["activity"]["stream_sequence"] == 1 && nccl_k["resources"].back() == token);
		nccl_ext.correlationId = 208;
		tracked_codec(out, *decode(&nccl_ext));
		kernel.correlationId = 208;
		const auto another = submit_tracked(kernel);
		assert(std::ranges::find(another.at("resources"), token) == another.at("resources").end());
		nccl_ext.externalId = 99;
		nccl_ext.correlationId = 209;
		tracked_codec(out, *decode(&nccl_ext));
		kernel.correlationId = 209;
		assert(submit_tracked(kernel).at("gap").at("reason") == "cupti_nccl_scope_unavailable");
		const auto unmapped = receive();
		assert(unmapped.at("activity").at("activity_kind") == "cuda_kernel");
		assert(std::ranges::none_of(unmapped.at("resources"),
		                            [](const auto& r) { return r.at("kind") == "cuda_external"; }));
		scope = stream_tracker->begin_observation();
		stream_tracker->on_enqueue_enter(205, 1, 10, false);
		stream_tracker->on_enqueue_exit(205, true, 1, 10, false);
		ActivityRecord reset{};
		reset.kind = CUPTI_ACTIVITY_KIND_RUNTIME;
		reset.cbid = CUPTI_RUNTIME_TRACE_CBID_cudaDeviceReset_v3020;
		tracked_codec(out, reset);
		assert(receive()["gap"]["reason"] == "cupti_context_generation_ended");
		assert(!stream_tracker->end_observation(scope));
		assert(!stream_tracker->begin_observation());
	}

	{
		auto file = std::string(path) + ".gpu";
		const std::string first(32, '1'), second(32, '2');
		std::ofstream(file) << Json{{"job_id", "job"},
		                            {"host_id", "node"},
		                            {"devices", Json::array({{{"uuid", first}, {"generation", 1}},
		                                                     {{"uuid", second}, {"generation", 2}}})}}
		                               .dump();
		assert(!setenv("ETRACE_DEVICE_MAP_FILE", file.c_str(), 1));
		auto order = std::make_shared<StreamOrderTracker>();
		CuptiCodec progress(order);
		CUpti_ActivityDevice5 gpu{};
		gpu.kind = CUPTI_ACTIVITY_KIND_DEVICE;
		for (auto id : {0u, 1u}) {
			gpu.id = id;
			std::memset(gpu.uuid.bytes, id ? 0x22 : 0x11, 16);
			progress(out, *decode(&gpu));
		}
		for (auto id : {301u, 302u, 303u, 304u}) {
			order->on_enqueue_enter(id, 1, 9, false);
			order->on_enqueue_exit(id, true, 1, 9, false);
			const uint64_t tokens[] = {10001, 10002};
			order->register_nccl_scope(id, tokens, id == 302 ? 2 : 1);
			CUpti_ActivityExternalCorrelation external{};
			external.kind = CUPTI_ACTIVITY_KIND_EXTERNAL_CORRELATION;
			external.externalKind = CUPTI_EXTERNAL_CORRELATION_KIND_CUSTOM1;
			external.externalId = id;
			external.correlationId = id;
			progress(out, *decode(&external));
			CUpti_ActivityMemcpyPtoP4 copy{};
			copy.kind = CUPTI_ACTIVITY_KIND_MEMCPY2;
			copy.correlationId = id;
			copy.streamId = 9;
			copy.contextId = 1;
			copy.bytes = 1024;
			copy.deviceId = id == 304 ? 1 : 0;
			copy.srcDeviceId = 0;
			copy.dstDeviceId = id == 303 ? 2 : 1;
			copy.start = 510;
			copy.end = 520;
			progress(out, *decode(&copy));
			auto record = receive();
			const auto& resources = record.at("resources");
			assert(std::ranges::none_of(resources,
			                            [](const auto& r) { return r.at("kind") == "cuda_external"; }));
			assert(std::ranges::find(resources, identity("cuda_memcpy_kind", "P2P", 1, "node")) !=
			       resources.end());
			assert(std::ranges::find(resources, identity("cuda_memcpy_bytes", "1024", 1, "node")) !=
			       resources.end());
			if (id == 301 || id == 304) {
				assert(record["activity"]["activity_kind"] == "communication_progress");
				assert(record["activity"]["end"]["raw_ns"] == 520);
				assert(std::ranges::find(resources, identity("nccl_copy_scope", "10001", 1, "node")) !=
				       resources.end());
				const auto direction = id == 301 ? "nccl_send_bytes" : "nccl_recv_bytes";
				assert(std::ranges::find(resources, identity(direction, "1024", 1, "node")) !=
				       resources.end());
			} else {
				assert(record["activity"]["activity_kind"] == "cuda_memcpy");
				assert(std::ranges::none_of(
				        resources, [](const auto& r) { return r.at("kind") == "nccl_copy_scope"; }));
			}
		}
		// A peer copy in the same launch scope must not consume the kernel's ready token.
		CUpti_ActivityExternalCorrelation launch{};
		launch.kind = CUPTI_ACTIVITY_KIND_EXTERNAL_CORRELATION;
		launch.externalKind = CUPTI_EXTERNAL_CORRELATION_KIND_CUSTOM1;
		launch.externalId = 301;
		launch.correlationId = 305;
		progress(out, *decode(&launch));
		KernelActivity peer_kernel{};
		peer_kernel.kind = CUPTI_ACTIVITY_KIND_CONCURRENT_KERNEL;
		peer_kernel.correlationId = launch.correlationId;
		peer_kernel.contextId = 1;
		peer_kernel.streamId = 9;
		peer_kernel.start = 525;
		peer_kernel.end = 565;
		order->on_enqueue_enter(305, 1, 9, false);
		order->on_enqueue_exit(305, true, 1, 9, false);
		progress(out, *decode(&peer_kernel));
		const auto after_copy = receive();
		const auto& bound = after_copy.at("resources");
		assert(after_copy.at("activity").at("activity_kind") == "cuda_nccl_kernel");
		assert(std::ranges::count(bound, identity("cuda_external", "10001", 1, "node")) == 1);
		assert(!unsetenv("ETRACE_DEVICE_MAP_FILE"));
	}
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
