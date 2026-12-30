#pragma once

#include <array>
#include <optional>
#include <string_view>

#include "causality/v1/events.pb.h"

namespace etrace::causality {
class ProbeBudget {
public:
	explicit ProbeBudget(const v1::CapabilitySnapshot& catalog);
	bool valid() const { return valid_; }
	bool measured() const { return profile_ != nullptr; }
	bool charge(const v1::SourceCapability& source);
	uint32_t resolution_ppm(const v1::SourceCapability& source, std::string_view gap) const;
	uint64_t normalized_delta(const ProbeBudget& base) const;
	double bottleneck_delta(const ProbeBudget& base) const;
	v1::ProbeCost total() const;
	const v1::SourceEstimate* estimate(const v1::SourceCapability&) const;

private:
	const v1::ProbeProfile* profile_;
	bool valid_ = true;
	std::array<uint64_t, 7> limit_{}, used_{};
};
}  // namespace etrace::causality
