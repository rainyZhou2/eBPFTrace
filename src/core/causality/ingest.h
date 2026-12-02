#pragma once

#include <cstddef>
#include <string_view>

#include "causality/v1/service.pb.h"

namespace etrace::causality {

inline constexpr size_t kFactBatchLimit = 4096;
inline constexpr size_t kFactBatchBytes = 8 * 1024 * 1024;

class FactWriter {
public:
	virtual ~FactWriter() = default;
	virtual void write_facts(std::string_view tenant, const v1::FactBatch& batch) = 0;
};

}  // namespace etrace::causality
