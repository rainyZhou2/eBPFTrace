#pragma once

#include "causality/v1/diagnosis.pb.h"
#include "platform/telemetry.h"

namespace etrace::causality {
class EvidenceMetrics {
public:
	explicit EvidenceMetrics(telemetry::Registry& registry);
	void observe(const v1::Diagnosis& diagnosis, const v1::WindowInput& input);

private:
	prometheus::Family<prometheus::Counter>& gaps;
	prometheus::Family<prometheus::Counter>& coverage;
	prometheus::Family<prometheus::Counter>& observed;
	prometheus::Family<prometheus::Counter>& closure;
};
}  // namespace etrace::causality
