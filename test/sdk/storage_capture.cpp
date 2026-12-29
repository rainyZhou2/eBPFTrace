// SPDX-License-Identifier: Apache-2.0
#include "storage_capture.h"
#include <array>
#include <thread>
#include "threefs_capture.h"

using namespace etrace::storage;

namespace {
struct Payload {
	struct Key {
		struct Chain {
			int chainId = 5, chainVer = 1;
		} vChainId;
		int chunkId = 23;
	} key;
	uint32_t offset = 0, length = 4096;
	bool isWrite() const { return true; }
};

struct WriteReq {
	Payload payload;
	uint32_t retryCount = 0;
	int tag = 9;
};

struct BatchReadReq {
	std::array<Payload, 1> payloads{};
	uint32_t retryCount = 0;
	int tag = 9;
};

struct StorageEventTrace {
	WriteReq updateReq;
	std::string clusterId = "cluster";
	int nodeId = 7, targetId = 13;
};

struct Mapper {
	std::string request(int tag, size_t index) const { return tag == 9 && !index ? "request" : "second"; }
	std::string chunk(int id) const { return id == 23 ? "chunk" : "other"; }
	std::string chain(int id) const { return id == 5 ? "chain" : "other"; }
	std::string version(int id) const { return std::to_string(id); }
	std::string target(int id) const { return id == 13 ? "t" : "other"; }
	std::string node(int id) const { return id == 7 ? "node" : "other"; }
};
}  // namespace

int main(int argc, char** argv) {
	if (argc != 3)
		return 2;
	const std::string mode = argv[2];
	const bool device = mode == "vector" || mode == "device" || mode == "invalid-page";
	const bool merged = mode == "merged" || mode == "both" || device;
	const bool multipart = mode == "multipart";
	const bool object = mode == "object" || multipart;
	Scope scope{"job", "cluster", "capture", "snap", "trainer", "trainer-boot", Role::Client};
	ObjectKey key{"endpoint", "bucket", "object", "v1", "", 0};
	if (multipart) {
		key.upload_id = "upload";
		key.part_no = 1;
	}
	Request request{"request", 1, mode == "object" ? Operation::Read : Operation::Write, 0, 4096, 10};
	ThreeFSKey file{"inode", 3, "chunk", "table", "1", "chain", "1"};
	Journal client(argv[1], "client", scope, mode == "overflow" ? 1 : 256);
	if (mode == "invalid")
		file.file_id = "/private/data";
	if (merged) {
		request.length = 2048;
		if (!client.request({"second", 1, Operation::Write, 2048, 2048, 12}, file))
			return 14;
	}
	if (mode == "concurrent") {
		std::array<std::jthread, 4> workers;
		for (size_t t = 0; t < workers.size(); ++t) {
			workers[t] = std::jthread([&, t]() {
				for (int i = 0; i < 32; ++i) {
					auto row = request;
					row.request_id = "request" + std::to_string(32 * t + i);
					if (!client.request(row, file))
						std::terminate();
				}
			});
		}
		for (auto& worker : workers)
			worker.join();
		return client.seal() && client.dropped() == 0 ? 0 : 1;
	}
	const bool native = device || mode == "rpc" || mode == "stale" || mode == "foreign";
	WriteReq rpc;
	if (device)
		rpc.payload.length = 2048;
	const Mapper mapper;
	BatchReadReq batch;
	bool accepted = false;
	if (mode == "batch-read" || mode == "bad-batch") {
		const std::array<FilePlacement, 1> placements{{{"inode", 3, 0, "table", "1"}}};
		auto files = std::span(placements).first(mode == "bad-batch" ? 0 : 1);
		size_t calls = 0;
		auto& result = ThreeFSObserver::send_reads(
		        client, batch, files, mapper,
		        [&](BatchReadReq& original) -> BatchReadReq& {
			        ++calls;
			        return original;
		        },
		        10);
		accepted = calls == 1 && &result == &batch;
		if (mode == "bad-batch")
			return accepted && !client.seal() && client.dropped() == 1 ? 0 : 1;
	} else if (native) {
		accepted = ThreeFSObserver::send_write(
		        client, rpc, {"inode", 3, 0, "table", "1"}, mapper,
		        [&](const WriteReq& original) { return &original == &rpc; }, 10);
	} else {
		accepted = object ? client.request(request, key) : client.request(request, file);
	}
	if (mode == "invalid")
		return !accepted && !client.seal() && client.dropped() == 1 ? 0 : 1;
	if (mode == "overflow")
		return accepted && !client.request(request, file) && !client.seal() && client.dropped() == 1 ? 0 : 1;
	if (!accepted || !client.flush())
		return 3;
	const std::array<std::string_view, 1> ids{"io"};
	auto second = key;
	second.part_no = 2;
	if (multipart) {
		const std::array<std::string_view, 2> winners{"io", "io2"};
		auto upload = key;
		upload.part_no = 0;
		if (!client.request({"second", 1, Operation::Write, 4096, 4096, 12}, second) ||
		    !client.multipart({"complete", 1, 85, Outcome::Satisfied, Predicate::All, 2, winners}, upload, 0,
		                      8192, Outcome::Satisfied, Outcome::Satisfied))
			return 11;
	} else if (!client.commit({"request", 1, 85, Outcome::Satisfied, Predicate::All, 1, ids}))
		return 4;
	if (!client.seal())
		return 4;
	scope.role = Role::Server;
	scope.host = "server";
	scope.boot = "boot";
	Journal server(argv[1], "server", scope);
	if (mode == "batch-read") {
		const TargetBinding binding{"io", "disk", "head", "a", 3, 2, false};
		auto status = ThreeFSObserver::handle_read(
		        server, batch, 0, "cluster", 7, 13, binding, 0, mapper,
		        [&](const BatchReadReq& request, size_t index) {
			        return &request == &batch && !index &&
			               server.submit_bio({"bio", 1}, 0, 4096, 20, ids) &&
			               server.end_bio({"bio", 1}, 70, Outcome::Satisfied, 4096);
		        });
		if (!status || !server.confirm("io", 80))
			return 22;
	} else if (device) {
		StorageEventTrace trace;
		trace.updateReq = rpc;
		TargetBinding binding{"io", "disk", "head", "a", 3, 2, true};
		if (!ThreeFSObserver::handle_update(server, trace, binding, 0, mapper,
		                                    [&](const auto& original) { return &original == &trace; }))
			return 20;
		binding.id = "second-io";
		trace.updateReq.tag = 10;
		trace.updateReq.payload.offset = 2048;
		const std::array<std::string_view, 2> owners{"io", "second-io"};
		const DeviceRef bio{"bio", 3}, tail{"bio", 4};
		const std::array<DeviceRef, 2> pages{{{"page", 1}, {"page", 2}}};
		auto submit = [&](DeviceRef ref, uint64_t offset, uint64_t length, uint64_t at, size_t count) {
			return mode == "vector"
			               ? server.submit_pages(ref, offset, length, at, std::span(pages).last(count),
			                                     {"disk", 2})
			               : server.submit_bio(ref, offset, length, at, std::span(owners).last(count));
		};
		if (!ThreeFSObserver::receive(server, trace, binding, 0, mapper) ||
		    !server.dirty("io", {"page", 1}, 0, 2048, 14) ||
		    !server.dirty("second-io", {"page", 2}, 2048, 2048, 15) ||
		    !server.page_writeback("io", {"page", 1}, "wb", 17) ||
		    !server.page_writeback("second-io", {"page", mode == "invalid-page" ? 1u : 2u}, "wb", 18) ||
		    !submit(bio, 0, 4096, 20, 2) || !server.dispatch_bio(bio, 24) ||
		    !server.end_bio(bio, 40, Outcome::Satisfied, 3072) || !submit(tail, 3072, 1024, 45, 1) ||
		    !server.end_bio(tail, 60, Outcome::Satisfied, 1024) || !server.flush_target("io", 70, 80) ||
		    !server.flush_target("second-io", 70, 80) || !server.confirm("io", 81) ||
		    !server.confirm("second-io", 82))
			return 21;
	} else {
		PhysicalIO io{"request", 1, "io", "t", "disk", 3, 2, "head", "a", 0, 4096, 20, !object};
		if (mode == "split" || mode == "short") {
			io.length = 2048;
			auto part = io;
			part.io_id = "first";
			io.offset = 2048;
			if (mode == "short")
				part.length = 4096;
			if (!server.issue(part) || !server.writeback("first", "wb", 15, 19) ||
			    !server.complete_write("first", 55, Outcome::Satisfied, 2048))
				return 12;
		}
		if (merged)
			io.physical_id = "bio";
		const std::array<RequestRef, 2> members{{{"request", 1}, {"second", 1}}};
		const bool split = mode == "split" || mode == "short";
		StorageEventTrace trace;
		if (mode == "stale")
			trace.updateReq.payload.key.chunkId = 24;
		if (mode == "foreign")
			trace.targetId = 14;
		const bool issued = native ? ThreeFSObserver::update(server, trace, io, 0, mapper)
		                           : server.issue(io, object ? &key : nullptr);
		if (mode == "foreign")
			return !issued && !server.seal() && server.dropped() == 1 ? 0 : 1;
		if (!issued || (split && !server.writeback("io", "wb", 15, 19)) || (merged && !server.merge("io", members)) ||
		    !server.dispatch("io", 24) || !server.complete("io", 70, Outcome::Satisfied))
			return 5;
		if (!object && mode != "missing" && !server.durable("io", 71, 80))
			return 6;
		const std::array<std::string_view, 2> segments{"first", "io"};
		auto parts = std::span<const std::string_view>(segments).first(split ? 2 : 0);
		if (!server.ack("io", 81, Outcome::Satisfied, parts))
			return 7;
		if (multipart &&
		    (!server.issue({"second", 1, "io2", "u", "other", 3, 2, "tail", "b", 4096, 4096, 21, false}, &second) ||
		     !server.complete("io2", 75, Outcome::Satisfied) || !server.ack("io2", 82, Outcome::Satisfied)))
			return 13;
		if (mode == "both" && !server.merged_ack("io", {"second", 1}, "projection", 83, Outcome::Satisfied))
			return 15;
	}
	if (!server.seal())
		return 7;
	scope.role = Role::Trainer;
	scope.host = "trainer";
	scope.boot = "trainer-boot";
	Journal trainer(argv[1], "trainer", scope);
	if (!trainer.checkpoint({"ckpt", 3, "s", "f", 1, 0, 0}))
		return 8;
	if (mode != "async" && !trainer.join("f", 3, 60, 86, Outcome::Satisfied))
		return 9;
	return trainer.seal() ? 0 : 10;
}
