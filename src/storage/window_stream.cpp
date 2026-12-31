#include "storage/window_stream.h"

#include "platform/digest.h"

namespace etrace::storage {

BoundedWindowAccumulator::BoundedWindowAccumulator(size_t max_events, size_t max_bytes)
    : max_events_(max_events), max_bytes_(max_bytes) {}

bool BoundedWindowAccumulator::offer_raw_row(std::string_view raw_row) {
	if (oversized_)
		return false;
	++raw_rows_;
	if (raw_rows_ > max_events_ || raw_row.size() > max_bytes_ - raw_bytes_) {
		oversized_ = true;
		unique_rows_.clear();
		return false;
	}
	raw_bytes_ += raw_row.size();
	if (!seen_digests_.emplace(sha256_hex(raw_row)).second)
		return true;
	if (unique_rows_.size() >= max_events_ || raw_row.size() > max_bytes_ - unique_bytes_) {
		oversized_ = true;
		unique_rows_.clear();
		return false;
	}
	unique_bytes_ += raw_row.size();
	unique_rows_.emplace_back(raw_row);
	return true;
}

}  // namespace etrace::storage
