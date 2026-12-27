#pragma once
#include "causality/solved.h"

namespace etrace::causality::detail {
class WorkloadIndex {
public:
	explicit WorkloadIndex(const Window& window);
	NodeBindings resolve(const v1::Event& event, size_t remaining) const;

private:
	using Step = std::tuple<std::string_view, std::string_view, std::string_view, uint64_t, uint64_t, uint64_t>;
	using Batch =
	        std::tuple<std::string_view, std::string_view, std::string_view, uint64_t, std::string_view, uint64_t>;
	const Window& window_;
	std::map<Step, std::vector<const v1::Event*>> steps_;
	std::map<Batch, const v1::Event*> batches_;
};
}  // namespace etrace::causality::detail
