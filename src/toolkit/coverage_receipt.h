#pragma once

#include "toolkit/clock_samples.h"
#include "toolkit/run_inventory.h"

namespace etrace::toolkit {
class CoverageReceipt {
public:
	CoverageReceipt(const std::filesystem::path&, const std::string& digest, const RunInventory&);
	void bind(const Member&, const recorder::ArchiveReader&, const ClockSamples&);
	void observe(uint32_t rank, const recorder::pb::FrameEntry&, const causality::v1::Event&, const ClockSamples&);
	bool declares(uint32_t rank) const;
	void finish(recorder::pb::CoverageLedger&, recorder::pb::MergeProvenance&, std::set<std::string>& gaps);

private:
	struct Source {
		uint32_t rank;
		std::string instance, archive_id, session_id, provider;
		uint64_t epoch, first, last, persisted;
		bool closed, blocked = false, bound = false;
		causality::CoverageWindow window;
	};
	void block(Source& source, const char* reason);
	std::string observer_, digest_;
	int64_t cutoff_ns_;
	std::map<std::string, Source> sources_;
	std::multimap<uint32_t, std::string> by_rank_;
	std::set<std::string> blockers_;
};
}  // namespace etrace::toolkit
