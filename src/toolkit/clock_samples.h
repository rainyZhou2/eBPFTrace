#pragma once

#include <map>
#include <optional>
#include <set>
#include "core/causality/common_coverage.h"
#include "core/causality/facts.h"
#include "recorder/archive.h"

namespace etrace::toolkit {
class ClockSamples {
public:
	void add(std::string_view bytes, const recorder::pb::CaptureMetadata& meta);
	void seal();
	uint64_t maximum_error_ns() const { return maximum_error_; }
	bool covers(const causality::v1::ClockStamp& stamp, std::set<std::string>& gaps) const;
	bool covers(uint64_t epoch, const causality::CoverageWindow& window) const;
	std::optional<int64_t> latest_receive_time(int64_t unix_ns) const;

private:
	struct Anchor {
		int64_t time_ns, offset_ns;
		uint64_t error_ns;
		bool operator==(const Anchor&) const = default;
	};
	bool contains(int64_t begin, int64_t end) const;
	std::map<int64_t, Anchor> samples_;
	std::map<int64_t, int64_t> spans_;
	std::map<int64_t, int64_t> receive_adjustments_;
	uint64_t epoch_ = 0, maximum_error_ = 0;
	std::string source_, rejected_;
};
}  // namespace etrace::toolkit
