#pragma once

#include <deque>
#include <map>
#include <semaphore>
#include <set>

#include "recorder/history.h"
#include "recorder/segment.h"

namespace etrace::recorder {
namespace fs = std::filesystem;
class Permit {
public:
	explicit Permit(std::binary_semaphore&);
	~Permit();
	Permit(const Permit&) = delete;
	Permit& operator=(const Permit&) = delete;

private:
	std::binary_semaphore& io_;
};

struct History::Impl {
	HistoryOptions options;
	pb::CaptureMetadata identity;
	const std::string scope;
	io::File lock;
	mutable std::binary_semaphore gate{1};
	HistoryStats counters;
	std::deque<internal::Segment> segments;
	std::map<internal::Key, std::string> committed;
	std::map<std::string, internal::Pin> pins;
	struct Publication {
		std::string request_id;
		bool same_scope;
		uint32_t revision = 1;
		std::string digest;
		std::string followup;
	};
	struct Revision {
		internal::Pin pin;
		uint64_t through = 0;
	};
	std::map<std::string, Publication> published, withdrawals;
	std::map<std::string, Revision> revisions;
	void watch(const internal::Pin& pin, uint64_t through);
	void observe_late(const internal::Record& record);
	void restore_revision(const ArchiveReader& reader);
	void restore_revisions();
	fs::path revision_path(const std::string& id, uint32_t revision) const;
	bool revision_ready(const std::string& id) const;
	static constexpr size_t max_withdrawals = 4096;
	void restore_withdrawals();
	std::string publishing;
	std::set<std::string> gaps;
	uint64_t writer = 0, seq = 0;
	bool active = false, failed = false, cancelled = false;
	std::map<std::string, unsigned> failures;
	double tokens = 0;
	int64_t refill = 0;

	Impl(HistoryOptions, pb::CaptureMetadata);
	void recover();
	void restore_segments();
	void restore_pins();
	void restore_wal();
	void restore_incidents();
	void quarantine(const fs::path&);
	void mark_failure();
	void check_healthy() const;
	void check_space(uint64_t bytes) const;
	void replenish();
	void charge(uint64_t bytes);
	void throttle(uint64_t bytes, std::stop_token stop, std::chrono::steady_clock::time_point deadline);
	void gc(uint64_t needed);
	void expire();
	void rotate();
	void deliver(const internal::Record&, std::string_view encoded);
	void append(pb::FrameEntry, std::string_view bytes);
	void pin(internal::Pin);
	void persist(const internal::Pin&);
	void extend(const internal::Segment&);
	void release(const std::string&);
	fs::path archive(const std::string&) const;
	fs::path publish(const std::string&, std::vector<std::string>, const Enrich&, std::stop_token);
	HistoryStats stats() const;
	int64_t continuous_since(int64_t now) const;
	bool pinned(const std::string&) const;
	bool same_scope(const pb::CaptureMetadata&) const;
};

int64_t monotonic_ns();
int64_t unix_ns();
bool overlaps_cutoff(const internal::Pin& pin, const internal::Record& record);
void check_id(const std::string&);
}  // namespace etrace::recorder
