#pragma once

#include <cstdint>
#include <string>

#include "causality/v1/diagnosis.pb.h"

namespace etrace::toolkit {

enum class SemanticLayer : uint8_t {
	none = 0,
	data = 1,
	judgment = 2,
	path = 3,
	metrics = 4,
};

struct SemanticComparisonResult {
	bool equivalent = true;
	bool release_blocking = false;
	SemanticLayer layer = SemanticLayer::none;
	std::string field_path;
	std::string summary;
};

SemanticComparisonResult compare_diagnosis_semantics(const causality::v1::Diagnosis& baseline,
                                                     const causality::v1::Diagnosis& candidate);

SemanticComparisonResult verify_restricted_projection(const causality::v1::Diagnosis& full_view,
                                                      const causality::v1::Diagnosis& restricted_view);

}  // namespace etrace::toolkit
