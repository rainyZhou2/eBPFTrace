#pragma once

#include <deque>
#include <map>
#include <nlohmann/json_fwd.hpp>
#include <set>
#include "analysis/collective.h"
#include "etrace/archive/v1/archive.pb.h"
#include "toolkit/run_inventory.h"

namespace etrace::toolkit {

// Merge-local index. Collectives borrows event fields, so the owned rows have stable addresses.
class HostArrivals {
public:
	HostArrivals() = default;
	HostArrivals(const HostArrivals&) = delete;
	HostArrivals& operator=(const HostArrivals&) = delete;
	void observe(const RunInventory&, const Member&, const archive::v1::CaptureMetadata&,
	             const causality::v1::Event&, bool clock_covered, uint64_t clock_error_ns);
	nlohmann::json report(const RunInventory&, const std::set<std::string>& gaps) const;

private:
	struct Round {
		const causality::v1::CollectiveActivity* descriptor = nullptr;
		bool incomplete = false;
	};
	std::deque<causality::v1::Event> events_;
	std::set<causality::EventKey> seen_;
	causality::Collectives groups_;
	std::map<causality::Collectives::Key, Round> rounds_;
	size_t bytes_ = 0;
	bool limited_ = false;
};
}  // namespace etrace::toolkit
