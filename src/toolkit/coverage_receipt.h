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
	bool verified_cut() const;
	void finish(recorder::pb::CoverageLedger&, recorder::pb::MergeProvenance&, std::set<std::string>& gaps);

private:
	struct Source {
		uint32_t rank;
		std::string instance, archive_id, session_id, provider;
		uint64_t epoch, first, last, persisted;
		bool closed, blocked = false, bound = false;
		causality::CoverageWindow window;
		std::string stream_id;
		uint64_t generation = 0;
	};
	struct Owner {
		uint32_t pid;
		std::string device, process_generation;
		uint64_t generation;
		bool device_observed = false;
		std::string process_scope;
	};
	void observe_owner(const recorder::pb::FrameEntry&, const causality::v1::Event&, Source&);
	void block(Source& source, const char* reason);
	recorder::pb::CoverageIntersection::Authority authority_;
	std::map<uint32_t, Owner> owners_;
	bool verified_cut_ = false;
	std::string observer_, digest_;
	int64_t cutoff_ns_;
	std::map<std::string, Source> sources_;
	std::multimap<uint32_t, std::string> by_rank_;
	std::set<std::string> blockers_;
};
}  // namespace etrace::toolkit
