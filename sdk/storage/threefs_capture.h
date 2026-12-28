// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "storage_capture.h"

#include <limits>

namespace etrace::storage {

// The inode generation, table and file offset are resolved by the client before mapping to a chunk.
struct FilePlacement {
	std::string file_id;
	uint64_t generation, chunk_base;
	std::string table, table_version;
};

// Instantiate where 3FS has constructed the actual RPC. The mapper produces opaque installation identities.
class ThreeFSObserver final {
public:
	template <class WriteReq, class Mapper>
	[[nodiscard]] static bool write(Journal& journal, const WriteReq& req, const FilePlacement& file, uint64_t at,
	                                const Mapper& mapper) noexcept {
		try {
			if (req.payload.isWrite())
				return client(journal, req, req.payload, 0, Operation::Write, file, at, mapper);
		} catch (...) {
			return journal.reject();
		}
		return journal.reject();
	}

	template <class BatchReadReq, class Mapper>
	[[nodiscard]] static bool read(Journal& journal, const BatchReadReq& req, size_t index,
	                               const FilePlacement& file, uint64_t at, const Mapper& mapper) noexcept {
		try {
			return client(journal, req, req.payloads.at(index), index, Operation::Read, file, at, mapper);
		} catch (...) {
			return journal.reject();
		}
	}

	template <class StorageEventTrace, class Mapper>
	[[nodiscard]] static bool update(Journal& journal, const StorageEventTrace& trace, const PhysicalIO& io,
	                                 uint64_t chunk_base, const Mapper& mapper) noexcept {
		try {
			const auto& req = trace.updateReq;
			if (req.payload.isWrite() && mapper.target(trace.targetId) == io.target)
				return server(journal, req, req.payload, 0, Operation::Write, trace.clusterId,
				              mapper.node(trace.nodeId), io, chunk_base, mapper);
		} catch (...) {
			return journal.reject();
		}
		return journal.reject();
	}

	template <class BatchReadReq, class Node, class Target, class Mapper>
	[[nodiscard]] static bool serve_read(Journal& journal, const BatchReadReq& req, size_t index,
	                                     std::string_view cluster, const Node& node, const Target& target,
	                                     const PhysicalIO& io, uint64_t chunk_base, const Mapper& mapper) noexcept {
		try {
			if (mapper.target(target) == io.target)
				return server(journal, req, req.payloads.at(index), index, Operation::Read, cluster,
				              mapper.node(node), io, chunk_base, mapper);
		} catch (...) {
			return journal.reject();
		}
		return journal.reject();
	}

	template <class StorageEventTrace, class Mapper>
	[[nodiscard]] static bool receive(Journal& journal, const StorageEventTrace& trace,
	                                  const TargetBinding& binding, uint64_t chunk_base,
	                                  const Mapper& mapper) noexcept {
		try {
			const auto& rpc = trace.updateReq;
			if (rpc.payload.isWrite())
				return target(journal, binding, rpc, rpc.payload, 0, Operation::Write, chunk_base,
				              trace.clusterId, mapper.node(trace.nodeId), mapper.target(trace.targetId), mapper);
		} catch (...) {
			return journal.reject();
		}
		return journal.reject();
	}

	template <class BatchReadReq, class Mapper, class Node, class Target>
	[[nodiscard]] static bool receive_read(Journal& journal, const BatchReadReq& req, size_t index,
	                                       std::string_view cluster, const Node& node, const Target& target_id,
	                                       const TargetBinding& binding, uint64_t chunk_base,
	                                       const Mapper& mapper) noexcept {
		try {
			return target(journal, binding, req, req.payloads.at(index), index, Operation::Read, chunk_base,
			              cluster, mapper.node(node), mapper.target(target_id), mapper);
		} catch (...) {
			return journal.reject();
		}
	}

private:
	template <class Rpc, class Payload, class Mapper>
	static bool target(Journal& journal, const TargetBinding& binding, const Rpc& rpc, const Payload& payload,
	                   size_t index, Operation op, uint64_t base, std::string_view cluster, std::string_view node,
	                   std::string_view target_id, const Mapper& mapper) {
		const auto& key = payload.key;
		if (!payload.length || base > std::numeric_limits<uint64_t>::max() - payload.offset ||
		    base + payload.offset > std::numeric_limits<uint64_t>::max() - payload.length)
			return journal.reject();
		return journal.target_threefs(
		        binding, {mapper.request(rpc.tag, index), uint64_t{rpc.retryCount} + 1, op,
		                  base + payload.offset, payload.length, 0},
		        target_id, cluster, node, mapper.chunk(key.chunkId), mapper.chain(key.vChainId.chainId),
		        mapper.version(key.vChainId.chainVer));
	}

	template <class Rpc, class Payload, class Mapper>
	static bool client(Journal& journal, const Rpc& rpc, const Payload& payload, size_t index, Operation op,
	                   const FilePlacement& file, uint64_t at, const Mapper& mapper) {
		if (!payload.length ||
		    file.chunk_base > std::numeric_limits<uint64_t>::max() - payload.offset - payload.length)
			return journal.reject();
		const auto& key = payload.key;
		return journal.request(
		        {mapper.request(rpc.tag, index), uint64_t{rpc.retryCount} + 1, op,
		         file.chunk_base + payload.offset, payload.length, at},
		        {file.file_id, file.generation, mapper.chunk(key.chunkId), file.table, file.table_version,
		         mapper.chain(key.vChainId.chainId), mapper.version(key.vChainId.chainVer)});
	}

	template <class Rpc, class Payload, class Mapper>
	static bool server(Journal& journal, const Rpc& rpc, const Payload& payload, size_t index, Operation op,
	                   std::string_view cluster, std::string_view node, const PhysicalIO& io, uint64_t base,
	                   const Mapper& mapper) {
		if (io.request_id != mapper.request(rpc.tag, index) || io.attempt != uint64_t{rpc.retryCount} + 1 ||
		    !payload.length || base > std::numeric_limits<uint64_t>::max() - payload.offset - payload.length)
			return journal.reject();
		const auto& key = payload.key;
		return journal.issue(io) &&
		       journal.bind_threefs(io.io_id, cluster, node, mapper.chunk(key.chunkId),
		                            mapper.chain(key.vChainId.chainId), mapper.version(key.vChainId.chainVer),
		                            op, base + payload.offset, payload.length);
	}
};

}  // namespace etrace::storage
