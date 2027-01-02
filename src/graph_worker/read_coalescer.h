#pragma once

#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <exception>
#include <functional>
#include <list>
#include <memory>
#include <mutex>
#include <stop_token>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "causality/v1/diagnosis.pb.h"

namespace etrace::causality {

struct WindowCacheKey {
	std::string tenant;
	std::string auth_digest;
	uint64_t route_epoch = 0;
	std::string job_attempt;
	int64_t begin_ns = 0;
	int64_t end_ns = 0;
	std::string target_source;
	uint64_t target_sequence = 0;
	std::string trace_filter;
	std::string partition_digest;
	int64_t cutoff_ns = 0;
	std::string policy_digest;
	uint32_t contract_revision = 1;
	size_t max_events = 0;
	size_t max_bytes = 0;
	std::string mode;
	bool immutable_snapshot = false;

	bool operator==(const WindowCacheKey&) const = default;
};

struct WindowCacheKeyHash {
	size_t operator()(const WindowCacheKey& key) const noexcept;
};

class InflightWindowCoalescer {
public:
	static constexpr size_t kHardMaxCacheBytes = 64ULL << 20;
	static constexpr size_t kMaxWorkers = 8;
	static constexpr size_t kMaxInflight = 1024;
	static constexpr size_t kMaxCacheEntries = 4096;
	using Loader = std::function<v1::WindowInput(std::stop_token)>;

	// A cancelled read holds its slot until its loader exits. Followers share the same slot.
	explicit InflightWindowCoalescer(size_t max_cache_bytes = 0, size_t max_inflight = 4);
	~InflightWindowCoalescer() noexcept;
	InflightWindowCoalescer(const InflightWindowCoalescer&) = delete;
	InflightWindowCoalescer& operator=(const InflightWindowCoalescer&) = delete;

	std::shared_ptr<const v1::WindowInput> load(const WindowCacheKey& key, std::stop_token stop,
	                                            const Loader& loader);
	size_t cached_bytes() const;
	// Outstanding readers may finish, but cannot populate the new cache generation.
	void clear();

private:
	struct Flight {
		std::condition_variable_any cv;
		std::stop_source shared_stop;
		size_t active_waiters = 0;
		bool abandoned = false;
		bool finished = false;
		std::shared_ptr<const v1::WindowInput> result;
		std::exception_ptr error;
	};

	struct TaskItem {
		WindowCacheKey key;
		std::shared_ptr<Flight> flight;
		Loader loader;
	};

	struct CachedEntry {
		WindowCacheKey key;
		std::shared_ptr<const v1::WindowInput> value;
		size_t bytes = 0;
	};

	struct SharedState {
		SharedState(size_t cap, size_t limit) : max_cache_bytes(cap), max_inflight(limit) {}

		void insert_cache_locked(const WindowCacheKey& key, std::shared_ptr<const v1::WindowInput> value,
		                         size_t bytes);

		const size_t max_cache_bytes;
		const size_t max_inflight;
		size_t outstanding = 0;
		std::mutex mu;
		std::condition_variable_any work_cv;
		bool shutting_down = false;
		size_t cached_bytes = 0;
		std::deque<TaskItem> queue;
		std::list<CachedEntry> lru;
		std::unordered_map<WindowCacheKey, std::list<CachedEntry>::iterator, WindowCacheKeyHash> cache;
		std::unordered_map<WindowCacheKey, std::shared_ptr<Flight>, WindowCacheKeyHash> inflight;
	};

	static void worker_loop(std::stop_token stop, std::shared_ptr<SharedState> state);

	std::shared_ptr<SharedState> state_;
	std::vector<std::jthread> workers_;
};

}  // namespace etrace::causality
