#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "core/causality/common_coverage.h"
#include "core/causality/contracts.h"

namespace etrace::causality {

struct WaitAccounting {
	uint64_t eligible_starts = 0;
	uint64_t opened = 0;
	uint64_t start_failed = 0;
	uint64_t open_at_begin = 0;
	uint64_t completed = 0;
	uint64_t cancelled = 0;
	uint64_t state_lost = 0;
	uint64_t open_at_end = 0;
};

struct DetailAccounting {
	uint64_t candidates = 0;
	uint64_t selected = 0;
	uint64_t policy_skipped = 0;
	uint64_t throttled = 0;
	uint64_t decision_failed = 0;
	uint64_t captured = 0;
	uint64_t capture_failed = 0;
	uint64_t inflight = 0;
};

struct SinkDeliveryLedger {
	std::vector<uint64_t> accepted_ids;
	std::vector<uint64_t> durable_ids;
	std::vector<uint64_t> pending_ids;
	std::vector<uint64_t> failed_ids;
};

struct SequenceRange {
	uint64_t first = 0;
	uint64_t last = 0;
	bool operator==(const SequenceRange&) const = default;
};

enum class LedgerStatus : uint8_t {
	complete = 0,
	partial = 1,
	invalid = 2,
};

struct EpochAuditResult {
	LedgerStatus status = LedgerStatus::invalid;
	uint64_t contiguous_watermark = 0;
	std::vector<SequenceRange> missing_ranges;
	uint64_t pre_sequence_unknown = 0;
	uint64_t tail_untried = 0;
	bool unclosed_tail = false;
	bool range_overflow = false;
	std::vector<CoverageInterval> unknown_intervals;
	std::string reason;
};

Status validate_accounting_equations(const WaitAccounting& waits, const DetailAccounting& details,
                                     const SinkDeliveryLedger* sink = nullptr);

class BoundedSequenceTracker {
public:
	explicit BoundedSequenceTracker(size_t max_disjoint_ranges = 1024, size_t max_recent_digests = 4096);

	Status observe(uint64_t sequence, std::string_view content_digest);
	void record_pre_sequence_drop(uint64_t count, CoverageInterval conservative_span);
	void record_tail_abort(uint64_t untried_count, CoverageInterval conservative_span);
	void mark_unclosed() noexcept { unclosed_tail_ = true; }

	uint64_t contiguous_watermark() const noexcept { return contiguous_watermark_; }
	EpochAuditResult finalize(uint64_t expected_terminal_seq) const;

private:
	void compact_ranges();

	size_t max_disjoint_ranges_;
	size_t max_recent_digests_;
	uint64_t contiguous_watermark_ = 0;
	uint64_t highest_seen_ = 0;
	std::vector<SequenceRange> ranges_;
	std::unordered_map<uint64_t, std::string> digests_;
	std::vector<uint64_t> digest_fifo_;
	size_t digest_cursor_ = 0;
	uint64_t pre_sequence_unknown_ = 0;
	uint64_t tail_untried_ = 0;
	std::vector<CoverageInterval> unknown_intervals_;
	bool unclosed_tail_ = false;
	bool range_overflow_ = false;
	bool has_conflict_ = false;
};

}  // namespace etrace::causality
