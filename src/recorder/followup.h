#pragma once

#include <string>
#include <string_view>

#include "recorder/history.h"

namespace etrace::recorder::internal {

class Followup {
public:
	explicit Followup(const pb::CaptureMetadata& metadata);
	bool is_parent(const causality::v1::FactBatch& batch) const;
	void observe(const causality::v1::FactBatch& batch);
	void receipt(std::string_view bytes);
	void write(ArchiveWriter& out) const;

private:
	bool settled() const;
	const pb::CaptureMetadata& metadata_;
	causality::v1::EventId target_;
	causality::v1::PlanOutcome activation_, terminal_;
	causality::v1::CaptureTrigger child_;
	std::string comparison_;
	int64_t begin_ = 0, end_ = 0;
	bool conflict_ = false;
};
}  // namespace etrace::recorder::internal
