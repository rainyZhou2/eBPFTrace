#pragma once
#include "causality/solved.h"

namespace etrace::causality::detail {
class WorkloadIndex {
public:
	explicit WorkloadIndex(const Window& window);
	NodeBindings resolve(const v1::Event& event, size_t remaining);

private:
	using Step = std::tuple<std::string_view, std::string_view, std::string_view, uint64_t, uint64_t, uint64_t>;
	using Batch =
	        std::tuple<std::string_view, std::string_view, std::string_view, uint64_t, std::string_view, uint64_t>;
	using Text = std::string_view;
	using CacheKey = std::tuple<Text, Text, Text, Text, uint64_t, Text, Text, uint64_t, Text, Text, Text, Text,
	                            Text, Text, uint32_t, uint64_t>;
	static CacheKey cache_key(const v1::Event& event);
	NodeBindings cache_branch(const v1::Event& event) const;
	std::map<CacheKey, std::map<Text, const v1::Event*>> cache_;
	size_t remaining_checks_;
	const Window& window_;
	std::map<Step, std::vector<const v1::Event*>> steps_;
	std::map<Batch, const v1::Event*> batches_;
};
}  // namespace etrace::causality::detail
