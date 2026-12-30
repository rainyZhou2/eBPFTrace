#pragma once

#include <atomic>
#include <functional>
#include <map>
#include <mutex>
#include <set>

#include "doctor/session.h"
#include "recorder/history.h"

namespace etrace::capture {
namespace pb = recorder::pb;
using Append = std::function<void(pb::FrameKind, std::string_view, const std::string&, const std::string&)>;

struct Summary {
	struct Wait {
		uint32_t tid;
		std::string comm;
		uint64_t blocked_ns, count;
	};
	Time end{};
	uint64_t batches = 0, events = 0, samples = 0;
	std::vector<Wait> top;
};

enum class ProfileMode { required, best_effort };

class BatchTap final : public storage::Writer {
public:
	BatchTap(Append append, size_t limit, storage::Writer* downstream = nullptr,
	         ProfileMode mode = ProfileMode::required);
	void write_batch(const model::Batch& batch) override;
	void open_waits(const doctor::Window& window, const model::Resource& resource);
	void defer_profile(bool defer) { defer_.store(defer); }
	Summary summary() const;
	uint64_t lost() const { return lost_.load(); }

private:
	void deliver(pb::FrameKind kind, std::string_view bytes, const std::string& id, const std::string& stream);
	Append append_;
	ProfileMode mode_;
	size_t limit_;
	storage::Writer* downstream_;
	std::atomic<uint64_t> lost_{0};
	std::atomic<bool> defer_{false};
	mutable std::mutex mutex_;
	Summary summary_;
};

class RecordLedger {
public:
	explicit RecordLedger(recorder::ArchiveWriter& writer) : writer_(writer) {}
	void append(pb::FrameKind kind, std::string_view raw, const std::string& id, const std::string& stream);
	void seal(uint64_t profile_loss, uint64_t fact_loss);

private:
	recorder::ArchiveWriter& writer_;
	std::map<std::string, pb::StreamCoverage> streams_;
	std::set<std::string, std::less<>> observed_;
	std::vector<causality::v1::FactBatch> evidence_;
	size_t bytes_ = 0;
	int events_ = 0;
	uint64_t archived_ = 0;
	bool truncated_ = false;
};

void seal_windows(recorder::ArchiveWriter& writer, const std::vector<causality::v1::FactBatch>& batches,
                  bool truncated);

}  // namespace etrace::capture
