#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <mutex>
#include <string>
#include <vector>

namespace etrace::causality {

struct RequestIdentity {
	std::string tenant_hash;
	std::string job_attempt;
	std::string diagnosis_id;
	uint64_t revision = 0;
	int64_t input_cutoff = 0;
	uint32_t attempt_no = 0;
	std::string worker_instance;
	uint64_t fence = 0;
};

enum class RequestStage : uint8_t {
	queue = 0,
	lease_wait = 1,
	poll_select = 2,
	read_scope = 3,
	decompress = 4,
	decode = 5,
	normalize = 6,
	solve = 7,
	save_input = 8,
	commit = 9,
	publish = 10,
	readback = 11,
	query_observed = 12,
};

struct StageSpan {
	RequestStage stage = RequestStage::queue;
	uint32_t span_id = 0;
	uint32_t parent_id = 0;
	int64_t start_mono_ns = 0;
	int64_t end_mono_ns = 0;
	uint64_t logical_bytes = 0;
	uint64_t physical_read_bytes = 0;
	uint32_t sql_queries = 0;
	bool read_stats_known = true;
};

struct RequestTraceRecord {
	RequestIdentity id;
	int64_t total_start_mono_ns = 0;
	int64_t total_end_mono_ns = 0;
	bool failed = false;
	std::vector<StageSpan> spans;

	uint64_t total_duration_ns() const noexcept;
	uint64_t covered_union_ns() const;
	uint64_t unaccounted_ns() const;
	double read_amplification() const;
};

class BoundedSlowWindowRing {
public:
	explicit BoundedSlowWindowRing(size_t capacity = 256, uint64_t slow_threshold_ns = 1400000000ULL);

	void record(RequestTraceRecord entry);
	std::vector<RequestTraceRecord> snapshot() const;
	uint64_t overflow_count() const noexcept;

private:
	size_t capacity_;
	uint64_t slow_threshold_ns_;
	mutable std::mutex mu_;
	std::deque<RequestTraceRecord> ring_;
	std::atomic<uint64_t> overflow_{0};
};

}  // namespace etrace::causality
