#pragma once

#include <array>
#include <chrono>
#include <memory>
#include <string>
#include <string_view>

#include "platform/spool.h"
#include "recorder/history.h"

namespace etrace::capture {
class LiveSchedule {
public:
	size_t next();
	static bool admits(size_t lane, uint64_t used, uint64_t cost, uint64_t capacity, size_t slots);

private:
	size_t cursor_ = 0;
};

class ForwardQueue {
public:
	using Kind = recorder::pb::FrameKind;
	ForwardQueue(const recorder::HistoryOptions&, const recorder::pb::CaptureMetadata&);
	uint64_t stage(recorder::History&, Kind, const std::string& id, std::string_view bytes);
	bool deliver(recorder::History&, std::chrono::milliseconds before);
	uint64_t bytes() const;
	uint64_t pending() const;
	uint64_t quarantined() const;
	uint64_t oldest_age_ms() const;

private:
	std::array<std::unique_ptr<spool::Spool>, 3> lanes_;
	std::array<int64_t, 3> oldest_{};
	std::string session_, scope_;
	uint64_t capacity_;
	std::chrono::milliseconds history_;
	LiveSchedule order_;
};

class ForwardPeriod {
public:
	ForwardPeriod(const recorder::HistoryOptions&, const recorder::pb::CaptureMetadata&, recorder::History&);
	bool interrupted() const { return interrupted_; }
	bool pending() const { return pending_; }
	void committed() { pending_ = true; }
	void seal(recorder::History&);
	void close();

private:
	void save();
	std::filesystem::path path_;
	std::string scope_, id_;
	std::chrono::milliseconds history_;
	int64_t begin_ns_;
	bool interrupted_ = false, pending_ = false;
};
}  // namespace etrace::capture
