#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

namespace etrace::causality {

struct JobWeight {
	std::string job;
	uint32_t weight = 1;
};

struct CostScheduling {
	bool enabled = false;
	size_t capacity = 256;
	uint64_t read_bytes_per_unit = 1 << 20;
	uint64_t cpu_us_per_unit = 10000;
	uint64_t aging_credit_per_second = 0;
	bool prioritize_first_revision = false;
	std::vector<JobWeight> weights;
	void validate() const;
};

struct DispatchStats {
	uint64_t read_bytes = 0;
	uint64_t thread_cpu_us = 0;
	uint64_t missing_reads = 0;
	uint64_t missing_cpu = 0;
	uint64_t saturated = 0;
};

}  // namespace etrace::causality
