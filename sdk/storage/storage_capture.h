// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <string_view>

namespace etrace::storage {
enum class Role { Client, Server, Trainer };
enum class Operation { Read, Write };
enum class Outcome { Satisfied, Error, Timeout, Cancelled };
enum class Predicate { All, Any, Quorum };

struct Scope {
	std::string job, cluster, capture_id, snapshot, host, boot;
	Role role;
};

struct Request {
	std::string request_id;
	uint64_t attempt;
	Operation operation;
	uint64_t offset, length, issue_ns;
};

struct RequestRef {
	std::string_view request_id;
	uint64_t attempt;
};

struct ThreeFSKey {
	std::string file_id;
	uint64_t file_generation;
	std::string chunk_id, table_id, table_version, chain_id, chain_version;
};

struct ObjectKey {
	std::string endpoint_scope, bucket_token, object_token, version_id, upload_id;
	uint32_t part_no;
};

struct TargetBinding {
	std::string id, device, role, fragment;
	uint64_t target_generation, device_generation;
	bool buffered;
	std::string retry_of{};
	uint64_t backoff_ns = 0;
};

struct DeviceRef {
	std::string_view id;
	uint64_t generation;
};

struct PhysicalIO {
	std::string request_id;
	uint64_t attempt;
	std::string io_id, target, device;
	uint64_t target_generation, device_generation;
	std::string role, fragment;
	uint64_t offset, length, issue_ns;
	bool buffered;
	std::string retry_of{};
	uint64_t backoff_ns = 0;
	std::string physical_id{};
};

struct Commit {
	std::string request_id;
	uint64_t attempt, at_ns;
	Outcome status;
	Predicate predicate;
	uint32_t required;
	std::span<const std::string_view> accepted;
	uint64_t decode_start_ns = 0, decode_ns = 0;
};

struct Checkpoint {
	std::string id;
	uint64_t generation;
	std::string shard, future;
	uint64_t job_attempt, step;
	uint32_t rank;
};

// One host, role and capture per journal. Concurrent hooks copy all borrowed data before returning.
// The creating thread owns flush/seal. Quiesce producers before sealing or destroying the journal.
class Journal final {
public:
	Journal(const std::string& directory, const std::string& name, const Scope& scope, size_t capacity = 1024);
	~Journal();
	Journal(const Journal&) = delete;
	Journal& operator=(const Journal&) = delete;

	[[nodiscard]] bool request(const Request&, const ThreeFSKey&) noexcept;
	[[nodiscard]] bool request(const Request&, const ObjectKey&) noexcept;
	[[nodiscard]] bool dirty(std::string_view target, DeviceRef page, uint64_t offset, uint64_t length,
	                         uint64_t at) noexcept;
	[[nodiscard]] bool page_writeback(std::string_view target, DeviceRef page, std::string_view writeback,
	                                  uint64_t at) noexcept;
	[[nodiscard]] bool submit_bio(DeviceRef bio, uint64_t offset, uint64_t length, uint64_t at,
	                              std::span<const std::string_view> targets) noexcept;
	[[nodiscard]] bool submit_pages(DeviceRef bio, uint64_t offset, uint64_t length, uint64_t at,
	                                std::span<const DeviceRef> pages, DeviceRef device = {}) noexcept;
	[[nodiscard]] bool dispatch_bio(DeviceRef bio, uint64_t at) noexcept;
	[[nodiscard]] bool end_bio(DeviceRef bio, uint64_t at, Outcome, uint64_t transferred) noexcept;
	[[nodiscard]] bool flush_target(std::string_view target, uint64_t begin, uint64_t end) noexcept;
	[[nodiscard]] bool confirm(std::string_view target, uint64_t at) noexcept;
	[[nodiscard]] bool issue(const PhysicalIO&, const ObjectKey* observed = nullptr) noexcept;
	[[nodiscard]] bool merge(std::string_view io, std::span<const RequestRef> requests) noexcept;
	[[nodiscard]] bool dispatch(std::string_view io, uint64_t at_ns) noexcept;
	[[nodiscard]] bool complete(std::string_view io, uint64_t at_ns, Outcome) noexcept;
	[[nodiscard]] bool complete_write(std::string_view io, uint64_t at_ns, Outcome, uint64_t written) noexcept;
	[[nodiscard]] bool writeback(std::string_view io, std::string_view id, uint64_t dirty_ns,
	                             uint64_t writeback_ns) noexcept;
	[[nodiscard]] bool merged_ack(std::string_view io, RequestRef member, std::string_view projection,
	                              uint64_t at_ns, Outcome) noexcept;
	[[nodiscard]] bool durable(std::string_view io, uint64_t begin_ns, uint64_t end_ns) noexcept;
	[[nodiscard]] bool ack(std::string_view io, uint64_t at_ns, Outcome,
	                       std::span<const std::string_view> segments = {}) noexcept;
	[[nodiscard]] bool commit(const Commit&) noexcept;
	[[nodiscard]] bool multipart(const Commit&, const ObjectKey&, uint64_t offset, uint64_t length,
	                             Outcome complete_status, Outcome metadata_status) noexcept;
	[[nodiscard]] bool checkpoint(const Checkpoint&) noexcept;
	[[nodiscard]] bool join(std::string_view future, uint64_t generation, uint64_t begin_ns, uint64_t end_ns,
	                        Outcome) noexcept;
	[[nodiscard]] bool flush();
	[[nodiscard]] bool seal();
	[[nodiscard]] uint64_t dropped() const noexcept;

private:
	friend class CheckpointGpu;
	[[nodiscard]] bool claim_join(std::string_view future, uint64_t generation, std::string_view boot,
	                              uint64_t now_ns) noexcept;
	[[nodiscard]] bool checkpoint_kernel(std::string_view binding) noexcept;
	friend class ThreeFSObserver;
	friend class LinuxWriteback;
	[[nodiscard]] bool reject() noexcept;
	[[nodiscard]] bool target_threefs(const TargetBinding&, const Request&, std::string_view target,
	                                  std::string_view cluster, std::string_view node, std::string_view chunk,
	                                  std::string_view chain, std::string_view version) noexcept;
	[[nodiscard]] bool bind_threefs(std::string_view io, std::string_view cluster, std::string_view node,
	                                std::string_view chunk, std::string_view chain, std::string_view version,
	                                Operation op, uint64_t offset, uint64_t length) noexcept;
	struct Impl;
	std::unique_ptr<Impl> impl_;
};
}  // namespace etrace::storage
