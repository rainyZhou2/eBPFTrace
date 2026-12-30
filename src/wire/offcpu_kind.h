#pragma once

#include <optional>
#include "causality/v1/events.pb.h"
#include "model/model.h"

namespace etrace::wire {
inline std::optional<causality::v1::ObservedInterval::Kind> offcpu_kind(model::OffCPUReason reason) {
	using Interval = causality::v1::ObservedInterval;
	switch (reason) {
		case model::OffCPUReason::blocked:
			return Interval::OFF_CPU_BLOCKED;
		case model::OffCPUReason::preempted:
			return Interval::OFF_CPU_PREEMPTED;
		case model::OffCPUReason::gpu:
			return Interval::GPU_HOST_WAIT;
		default:
			return std::nullopt;
	}
}
}  // namespace etrace::wire
