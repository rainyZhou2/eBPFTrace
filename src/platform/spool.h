#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <deque>
#include <list>
#include <optional>
#include <semaphore>
#include <string>
#include <string_view>
#include <vector>

namespace etrace::spool {

struct Record {
	std::string id;
	std::string data;
};

// One writer process owns each directory. Record contents remain readable by older agents.
class Spool {
public:
	using Clock = std::chrono::steady_clock;
	enum class Lane { fifo, recent, backlog };
	Spool(std::string dir, int64_t max_bytes);
	void put(std::string_view data, std::vector<Record>* evictions = nullptr);
	// A single consumer may advance the recent cutoff. Reopened records are backlog.
	std::optional<Record> peek(Lane lane = Lane::fifo, Clock::time_point cutoff = {});
	void ack(const std::string& id);
	void quarantine(const std::string& id);
	size_t size() const { return count_.load(); }
	int64_t bytes() const { return size_.load(); }
	uint64_t evicted() const { return evicted_.load(); }
	uint64_t corrupted() const { return corrupted_.load(); }

private:
	struct Entry {
		std::string name;
		int64_t size;
		Clock::time_point queued = Clock::time_point::min();
	};
	using Entries = std::list<Entry>;
	void remove(Entries::iterator it, bool damaged);
	void erase(const std::string& id, bool damaged);
	void trim(std::vector<Record>*);
	void trim_bad();
	std::optional<Record> read(const Entry& entry);
	std::string dir_;
	int64_t max_bytes_;
	std::binary_semaphore io_{1};
	std::atomic<size_t> count_{0};
	std::atomic<int64_t> size_{0};
	Entries entries_;
	Entries::iterator recent_ = entries_.end();
	std::deque<Entry> bad_;
	int64_t bad_bytes_ = 0;
	std::atomic<uint64_t> evicted_{0}, corrupted_{0};
};
}  // namespace etrace::spool
