#pragma once

#include <optional>

#include "analysis/device_coverage.h"

namespace etrace::causality {

// All pointers borrow verified records from one immutable solve window.
struct NcclBinding {
	const v1::Event* ready;
	const v1::Event* kernel;
	const DeviceCoverage* coverage;
};

std::optional<NcclBinding> bind_nccl(const Window& window, const v1::Event& ready, const DeviceCoverage& coverage);
bool matches_nccl_wait(const v1::Event& observation, const v1::Event& done, const NcclBinding& local,
                       const NcclBinding& peer, TimeRange begin, TimeRange end);

}  // namespace etrace::causality
