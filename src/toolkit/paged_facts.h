#pragma once

#include <functional>
#include <memory>
#include "recorder/archive.h"
#include "toolkit/window_builder.h"

namespace etrace::toolkit {

void strip_page_indices(recorder::pb::OfflinePages& pages);

class PagedFacts {
public:
	using Domain = std::function<std::string(const causality::v1::Event&)>;
	using Observer = std::function<void(const causality::v1::EventId&)>;

	PagedFacts(std::string tenant, std::string job, const causality::SolveBudget& budget,
	           std::string_view inventory_digest = {});
	~PagedFacts();
	PagedFacts(const PagedFacts&) = delete;
	PagedFacts& operator=(const PagedFacts&) = delete;

	void add(causality::v1::Event event, std::string wire_digest = {});
	void seal(const causality::v1::EventId& target = {}, const causality::v1::ImpactFilter* impact = nullptr,
	          const Domain& domain = {}, const Observer& observe = {});
	std::vector<causality::v1::WindowInput> windows(bool truncated,
	                                                const recorder::pb::OfflinePages& previous = {});
	uint64_t duplicates() const;
	const recorder::pb::OfflinePages& manifest() const;
	const std::optional<causality::v1::Diagnosis>& folded() const;

private:
	struct Impl;
	std::unique_ptr<Impl> impl_;
};

}  // namespace etrace::toolkit
