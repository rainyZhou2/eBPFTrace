#pragma once

#include <cstddef>
#include <set>
#include <string>
#include <string_view>
#include <vector>

namespace etrace::storage {

class BoundedWindowAccumulator {
public:
	BoundedWindowAccumulator(size_t max_events, size_t max_bytes);

	bool offer_raw_row(std::string_view raw_row);

	bool oversized() const noexcept { return oversized_; }
	size_t raw_rows() const noexcept { return raw_rows_; }
	size_t raw_bytes() const noexcept { return raw_bytes_; }
	const std::vector<std::string>& unique_rows() const noexcept { return unique_rows_; }

private:
	size_t max_events_;
	size_t max_bytes_;
	size_t raw_rows_ = 0;
	size_t raw_bytes_ = 0;
	size_t unique_bytes_ = 0;
	bool oversized_ = false;
	std::set<std::string> seen_digests_;
	std::vector<std::string> unique_rows_;
};

}  // namespace etrace::storage
