#pragma once

#include <functional>
#include <memory>
#include <string_view>
#include "causality/engine.h"

namespace etrace::toolkit {
class PageSort {
public:
	PageSort(std::string job, const causality::SolveBudget& budget);
	~PageSort();
	PageSort(const PageSort&) = delete;
	PageSort& operator=(const PageSort&) = delete;
	void add(causality::v1::Event event, std::string wire_digest);
	uint64_t merge(const std::function<void(causality::v1::Event&)>& accept);
	uint64_t write(std::string_view bytes);
	std::string read(uint64_t offset, uint64_t size);
	uint64_t written() const;
	uint64_t read_bytes() const;
	uint64_t remaining() const;

private:
	struct Impl;
	std::unique_ptr<Impl> impl_;
};
}  // namespace etrace::toolkit
