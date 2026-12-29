#include "publisher.h"
#include "receive_probe.h"

#include <nccl/err.h>
#include <nccl/profiler.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cassert>
#include <cstring>
#include <fstream>
#include <set>
#include <thread>

extern "C" ncclProfiler_v5_t ncclProfiler_v5;
extern "C" int etrace_nccl_operation_begin(uint64_t token, uint32_t attempt);
extern "C" int etrace_nccl_operation_end(uint64_t token);

using etrace::sdk::Json;

namespace {

void test_callbacks(int socket, bool overflow, bool sending = false) {
	void* context = nullptr;
	int mask = 0;
	assert(ncclProfiler_v5.init(&context, 77, &mask, nullptr, 1, 80, 0, nullptr) == ncclSuccess);
	ncclProfilerEventDescr_v5_t call{};
	call.type = ncclProfileColl;
	call.rank = 0;
	call.coll.func = "AllReduce";
	call.coll.count = 16;
	call.coll.datatype = "ncclFloat32";
	void* task = nullptr;
	assert(ncclProfiler_v5.startEvent(context, &task, &call) == ncclSuccess && task);
	assert(mask & ncclProfileNetPlugin);
	ncclProfilerEventDescr_v5_t kernel{};
	kernel.type = ncclProfileKernelCh;
	kernel.parentObj = task;
	void* handle = nullptr;
	assert(ncclProfiler_v5.startEvent(context, &handle, &kernel) == ncclSuccess && handle);
	for (int i = 0; i < (overflow ? 70 : 4); ++i) {
		ncclProfilerEventDescr_v5_t proxy{};
		proxy.type = ncclProfileProxyOp;
		proxy.parentObj = task;
		proxy.proxyOp.pid = getpid();
		proxy.proxyOp.channelId = i % 2;
		proxy.proxyOp.isSend = sending;
		proxy.proxyOp.peer = overflow ? 1 + i / 2 : 1 + (i % 3) / 2;
		proxy.proxyOp.nSteps = 1;
		void* op = nullptr;
		assert(ncclProfiler_v5.startEvent(context, &op, &proxy) == ncclSuccess);
		if (!op) {
			assert(overflow);
			continue;
		}
		ncclProfilerEventDescr_v5_t step{};
		step.type = ncclProfileProxyStep;
		step.parentObj = op;
		step.proxyStep.step = i;
		void* child = nullptr;
		assert(ncclProfiler_v5.startEvent(context, &child, &step) == ncclSuccess && child);
		if (!sending)
			assert(ncclProfiler_v5.recordEventState(child, ncclProfilerProxyStepRecvWait, nullptr) ==
			       ncclSuccess);
		if (!sending && !overflow && i >= 1) {
			ncclProfilerNetIbDescr_v1_t data{};
			data.type = ncclProfileQp;
			data.qp.qpNum = 17;
			data.qp.wr_id = 82;
			ncclProfilerEventDescr_v5_t net{};
			net.type = ncclProfileNetPlugin;
			net.parentObj = child;
			net.netPlugin.id = NCCL_PROFILER_NET_TYPE_IB | NCCL_PROFILER_NET_IB_VER;
			net.netPlugin.data = &data;
			void* network = nullptr;
			assert(ncclProfiler_v5.startEvent(context, &network, &net) == ncclSuccess);
			etrace_receive_tag tag{};
			if (i == 1) {
				data.qp.qpNum = 18;
				assert(ncclProfiler_v5.startEvent(context, &network, &net) == ncclSuccess);
				etrace_receive_tag second{};
				assert(!etrace_nccl_take_receive(0, 18, 82, &second) && second.epoch == 9);
				assert(!etrace_nccl_take_receive(0, 17, 82, &tag) && tag.epoch == 9);
				assert(std::strcmp(tag.value, second.value) != 0);
				assert(std::string(tag.value).ends_with(":0:1:0:1:1"));
			} else if (i == 2) {
				assert(etrace_nccl_take_receive(0, 18, 82, &tag));
			} else {
				assert(ncclProfiler_v5.startEvent(context, &network, &net) == ncclSuccess);
			}
			assert(etrace_nccl_take_receive(0, 17, 82, &tag));
		}
		if (!overflow || i < 2) {
			ncclProfilerEventStateArgs_v5_t args{};
			args.proxyStep.transSize = 32;
			const auto phase = sending ? ncclProfilerProxyStepSendWait : ncclProfilerProxyStepRecvFlushWait;
			assert(ncclProfiler_v5.recordEventState(child, phase, &args) == ncclSuccess);
		}
		assert(ncclProfiler_v5.stopEvent(child) == ncclSuccess);
		assert(ncclProfiler_v5.stopEvent(op) == ncclSuccess);
	}
	assert(ncclProfiler_v5.stopEvent(handle) == ncclSuccess);
	assert(ncclProfiler_v5.stopEvent(task) == ncclSuccess);
	assert(ncclProfiler_v5.finalize(context) == ncclSuccess);
	std::set<std::string> transfers;
	std::set<unsigned> segments;
	bool gap = false;
	bool complete = false;
	char bytes[65536];
	for (;;) {
		const auto n = recv(socket, bytes, sizeof(bytes), MSG_DONTWAIT);
		if (n < 0)
			break;
		auto row = Json::parse(bytes, bytes + n);
		if (row.contains("gap")) {
			gap |= row["gap"]["reason"] == "peer_slot_overflow";
		} else if (row["collective"]["phase"] == "TRANSFER") {
			assert(row["collective"].contains("segment"));
			assert(row["collective"]["role"] == (sending ? "SEND" : "RECV"));
			assert(row["collective"]["phase_origin"] == "nccl_proxy_callback");
			assert(row["collective"]["channel"] == row["collective"]["segment"].get<int>() % 2);
			if (sending) {
				assert(!row["collective"].contains("transport_id"));
			} else if (row["collective"]["segment"] == 0) {
				assert(row["collective"]["transport_id"] == "rdma-segment");
				assert(row["collective"]["connection_epoch"] == 3);
				assert(row["collective"]["outcome"] == "SATISFIED");
				assert(row["collective"]["bytes"] == 64);
				assert(row["resources"][2]["kind"] == "rdma_segment_bytes");
				assert(row["resources"].back()["kind"] == "rdma_transfer");
			} else if (row["collective"]["segment"] == 1) {
				assert(row["resources"].size() == 5 && row["resources"][3]["kind"] == "rdma_receive");
				assert(row["resources"].back()["kind"] == "rdma_receive");
				assert(!row["collective"].contains("transport_id"));
			} else {
				assert(row["resources"].back()["kind"] == "rdma_segment_bytes");
				assert(!row["collective"].contains("transport_id"));
			}
			segments.insert(row["collective"]["segment"].get<unsigned>());
			transfers.insert(row["resources"][1]["opaque_id"].get<std::string>());
		} else if (row["collective"]["phase"] == "DEVICE_COMPLETE") {
			complete = row.at("point_predecessors_complete").get<bool>();
		}
	}
	if (overflow) {
		assert(gap && !complete);
	} else {
		assert(transfers.size() == 3 && segments.size() == 4 && complete && !gap);
	}
}

void test_large_group(int socket) {
	void* context = nullptr;
	int mask = 0;
	assert(ncclProfiler_v5.init(&context, 77, &mask, nullptr, 1, 4097, 0, nullptr) == ncclSuccess);
	timeval limit{3, 0};
	assert(setsockopt(socket, SOL_SOCKET, SO_RCVTIMEO, &limit, sizeof(limit)) == 0);
	std::jthread consume([socket] {
		unsigned seen = 0, chunks = 0;
		std::string digest;
		for (;;) {
			char bytes[65537];
			const auto n = recv(socket, bytes, sizeof(bytes), 0);
			assert(n > 0 && n <= 65536);
			const auto row = Json::parse(bytes, bytes + n);
			assert(row.at("contract_revision") == 1);
			if (row.contains("group_membership")) {
				const auto& c = row.at("group_membership");
				assert(c.at("chunk_index") == chunks++ && c.at("count") == 4097);
				assert(c.at("mappings").size() <= 256);
				for (const auto& binding : c.at("mappings"))
					assert(binding.at("local_rank") == seen++);
				digest = c.at("digest");
			} else {
				const auto& c = row.at("collective");
				assert(seen == 4097 && chunks >= 17 && !c.contains("members"));
				assert(c.at("rank_space") == "RANK_LOCAL" && c.at("membership_ref") == digest);
				assert(c.at("device").at("generation") == "4");
				assert(row.at("resources").back().at("kind") == "process");
				if (c.at("phase") == "ENQUEUED")
					return;
			}
		}
	});
	ncclProfilerEventDescr_v5_t call{};
	call.type = ncclProfileColl;
	call.coll.func = "AllReduce";
	call.coll.count = 8;
	call.coll.datatype = "ncclFloat32";
	void* task = nullptr;
	assert(ncclProfiler_v5.startEvent(context, &task, &call) == ncclSuccess && task);
	assert(ncclProfiler_v5.stopEvent(task) == ncclSuccess);
	assert(ncclProfiler_v5.finalize(context) == ncclSuccess);
}

}  // namespace

int main() {
	const char* path = std::getenv("ETRACE_FACT_SOCKET");
	sockaddr_un address{};
	assert(path && std::strlen(path) < sizeof(address.sun_path));
	address.sun_family = AF_UNIX;
	std::memcpy(address.sun_path, path, std::strlen(path) + 1);
	const int fd = socket(AF_UNIX, SOCK_DGRAM, 0);
	assert(fd >= 0 && bind(fd, reinterpret_cast<sockaddr*>(&address), sizeof(address)) == 0);
	assert(etrace_nccl_operation_begin(0, 1) != 0);
	assert(etrace_nccl_operation_begin(41, 1) == 0);
	assert(etrace_nccl_operation_begin(42, 1) != 0);
	assert(etrace_nccl_operation_end(42) != 0);
	assert(etrace_nccl_operation_end(41) == 0);
	auto mapping = std::string(path) + ".rdma";
	{
		std::ofstream file(mapping);
		file << R"({"job_id":"job","host_id":"node","segments":[{"group_uuid":"nccl-000000000000004d",
		 "epoch":9,"sequence_namespace":"nccl_v5:AllReduce","sequence":0,"rank":0,"peer_rank":1,"channel":0,
		 "segment":0,"attempt":0,"bytes":32,"transfer_id":"rdma-segment","connection_epoch":3}]})";
		assert(file.good());
	}
	assert(setenv("ETRACE_TRANSPORT_MAP_FILE", mapping.c_str(), 1) == 0);
	test_callbacks(fd, false);
	assert(unsetenv("ETRACE_TRANSPORT_MAP_FILE") == 0);
	assert(unlink(mapping.c_str()) == 0);
	test_callbacks(fd, false, true);
	test_callbacks(fd, true);
	test_large_group(fd);
	close(fd);
}
