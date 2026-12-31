#include "core/causality/epoch_ledger.h"

#include <algorithm>
#include <limits>

namespace etrace::causality {
namespace {

bool checked_sum_equals(uint64_t expected, std::initializer_list<uint64_t> terms) {
	uint64_t acc = 0;
	for (uint64_t term : terms) {
		if (term > std::numeric_limits<uint64_t>::max() - acc)
			return false;
		acc += term;
	}
	return acc == expected;
}

bool unique_sorted(std::vector<uint64_t>& ids) {
	std::ranges::sort(ids);
	return std::ranges::adjacent_find(ids) == ids.end();
}

}  // namespace

Status validate_accounting_equations(const WaitAccounting& waits, const DetailAccounting& details,
                                     const SinkDeliveryLedger* sink) {
	if (!checked_sum_equals(waits.eligible_starts, {waits.opened, waits.start_failed}))
		return Status::Invalid("wait start accounting mismatch");

	uint64_t total_open = 0;
	if (waits.opened > std::numeric_limits<uint64_t>::max() - waits.open_at_begin)
		return Status::Invalid("wait open balance overflow");
	total_open = waits.open_at_begin + waits.opened;
	if (!checked_sum_equals(total_open, {waits.completed, waits.cancelled, waits.state_lost, waits.open_at_end}))
		return Status::Invalid("wait lifecycle balance mismatch");

	if (!checked_sum_equals(details.candidates,
	                        {details.selected, details.policy_skipped, details.throttled, details.decision_failed}))
		return Status::Invalid("detail selection accounting mismatch");

	if (!checked_sum_equals(details.selected, {details.captured, details.capture_failed, details.inflight}))
		return Status::Invalid("detail capture accounting mismatch");

	if (sink != nullptr) {
		auto accepted = sink->accepted_ids;
		auto durable = sink->durable_ids;
		auto pending = sink->pending_ids;
		auto failed = sink->failed_ids;
		if (!unique_sorted(accepted) || !unique_sorted(durable) || !unique_sorted(pending) ||
		    !unique_sorted(failed))
			return Status::Invalid("duplicate event identifier in sink ledger");
		std::vector<uint64_t> partitioned;
		partitioned.reserve(durable.size() + pending.size() + failed.size());
		partitioned.insert(partitioned.end(), durable.begin(), durable.end());
		partitioned.insert(partitioned.end(), pending.begin(), pending.end());
		partitioned.insert(partitioned.end(), failed.begin(), failed.end());
		if (!unique_sorted(partitioned) || partitioned != accepted)
			return Status::Invalid("sink final states are not a disjoint partition of accepted ids");
	}
	return Status::Ok();
}

BoundedSequenceTracker::BoundedSequenceTracker(size_t max_disjoint_ranges, size_t max_recent_digests)
    : max_disjoint_ranges_(std::max<size_t>(1, max_disjoint_ranges)),
      max_recent_digests_(std::max<size_t>(1, max_recent_digests)) {}

Status BoundedSequenceTracker::observe(uint64_t sequence, std::string_view content_digest) {
	if (sequence == 0)
		return Status::Invalid("sequence number must be positive");

	if (const auto it = digests_.find(sequence); it != digests_.end()) {
		if (it->second != content_digest) {
			has_conflict_ = true;
			return Status::Conflict("conflicting payload for identical sequence number");
		}
		return Status::Ok();
	}

	const bool already_covered =
	        sequence <= contiguous_watermark_ || std::ranges::any_of(ranges_, [&](const SequenceRange& r) {
		        return sequence >= r.first && sequence <= r.last;
	        });
	if (already_covered) {
		range_overflow_ = true;
	}

	if (digests_.size() >= max_recent_digests_ && !digest_fifo_.empty()) {
		const uint64_t evicted = digest_fifo_[digest_cursor_];
		digests_.erase(evicted);
		digest_fifo_[digest_cursor_] = sequence;
		digest_cursor_ = (digest_cursor_ + 1) % max_recent_digests_;
	} else {
		digest_fifo_.push_back(sequence);
	}
	digests_.emplace(sequence, std::string(content_digest));
	highest_seen_ = std::max(highest_seen_, sequence);

	if (already_covered)
		return Status::Ok();

	ranges_.push_back({sequence, sequence});
	compact_ranges();
	return Status::Ok();
}

void BoundedSequenceTracker::compact_ranges() {
	if (ranges_.empty())
		return;
	std::ranges::sort(ranges_, [](const SequenceRange& a, const SequenceRange& b) {
		return std::tie(a.first, a.last) < std::tie(b.first, b.last);
	});
	std::vector<SequenceRange> merged;
	merged.reserve(ranges_.size());
	for (const auto& range : ranges_) {
		if (range.last <= contiguous_watermark_)
			continue;
		if (range.first <= contiguous_watermark_ + 1) {
			contiguous_watermark_ = std::max(contiguous_watermark_, range.last);
			continue;
		}
		if (!merged.empty() && range.first <= merged.back().last + 1) {
			merged.back().last = std::max(merged.back().last, range.last);
		} else {
			merged.push_back(range);
		}
	}
	if (merged.size() > max_disjoint_ranges_) {
		range_overflow_ = true;
		merged.resize(max_disjoint_ranges_);
	}
	ranges_ = std::move(merged);
}

void BoundedSequenceTracker::record_pre_sequence_drop(uint64_t count, CoverageInterval conservative_span) {
	if (count == 0)
		return;
	if (count > std::numeric_limits<uint64_t>::max() - pre_sequence_unknown_)
		pre_sequence_unknown_ = std::numeric_limits<uint64_t>::max();
	else
		pre_sequence_unknown_ += count;
	if (conservative_span.begin_ns < conservative_span.end_ns && unknown_intervals_.size() < max_disjoint_ranges_)
		unknown_intervals_.push_back(conservative_span);
}

void BoundedSequenceTracker::record_tail_abort(uint64_t untried_count, CoverageInterval conservative_span) {
	unclosed_tail_ = true;
	if (untried_count > std::numeric_limits<uint64_t>::max() - tail_untried_)
		tail_untried_ = std::numeric_limits<uint64_t>::max();
	else
		tail_untried_ += untried_count;
	if (conservative_span.begin_ns < conservative_span.end_ns && unknown_intervals_.size() < max_disjoint_ranges_)
		unknown_intervals_.push_back(conservative_span);
}

EpochAuditResult BoundedSequenceTracker::finalize(uint64_t expected_terminal_seq) const {
	if (has_conflict_)
		return {.status = LedgerStatus::invalid, .reason = "conflicting_sequence_payload"};
	if (highest_seen_ > expected_terminal_seq)
		return {.status = LedgerStatus::invalid, .reason = "sequence_exceeds_declared_terminal"};

	EpochAuditResult result{
	        .status = LedgerStatus::complete,
	        .contiguous_watermark = contiguous_watermark_,
	        .pre_sequence_unknown = pre_sequence_unknown_,
	        .tail_untried = tail_untried_,
	        .unclosed_tail = unclosed_tail_,
	        .range_overflow = range_overflow_,
	        .unknown_intervals = unknown_intervals_,
	};

	uint64_t cursor = contiguous_watermark_;
	for (const auto& range : ranges_) {
		if (range.first > expected_terminal_seq)
			break;
		if (range.first > cursor + 1)
			result.missing_ranges.push_back({cursor + 1, range.first - 1});
		cursor = std::min(expected_terminal_seq, range.last);
	}
	if (cursor < expected_terminal_seq)
		result.missing_ranges.push_back({cursor + 1, expected_terminal_seq});

	if (!result.missing_ranges.empty() || result.pre_sequence_unknown > 0 || result.unclosed_tail ||
	    result.range_overflow || contiguous_watermark_ != expected_terminal_seq) {
		result.status = LedgerStatus::partial;
	}
	return result;
}

}  // namespace etrace::causality
