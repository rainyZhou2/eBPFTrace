#include "graph_worker/read_coalescer.h"

#include <algorithm>

#include "platform/error.h"

namespace etrace::causality {

size_t WindowCacheKeyHash::operator()(const WindowCacheKey& k) const noexcept {
	size_t h = 0;
	auto mix = [&h](size_t v) { h ^= v + 0x9e3779b97f4a7c15ULL + (h << 6) + (h >> 2); };
	const std::hash<std::string> sh;
	const std::hash<uint64_t> uh;
	mix(sh(k.tenant));
	mix(sh(k.auth_digest));
	mix(uh(k.route_epoch));
	mix(sh(k.job_attempt));
	mix(uh(static_cast<uint64_t>(k.begin_ns)));
	mix(uh(static_cast<uint64_t>(k.end_ns)));
	mix(sh(k.target_source));
	mix(uh(k.target_sequence));
	mix(sh(k.trace_filter));
	mix(sh(k.partition_digest));
	mix(uh(static_cast<uint64_t>(k.cutoff_ns)));
	mix(sh(k.policy_digest));
	mix(uh(k.contract_revision));
	mix(uh(k.max_events));
	mix(uh(k.max_bytes));
	mix(sh(k.mode));
	mix(uh(k.immutable_snapshot ? 1 : 0));
	return h;
}

InflightWindowCoalescer::InflightWindowCoalescer(size_t max_cache_bytes, size_t max_inflight)
    : state_(std::make_shared<SharedState>(std::min(max_cache_bytes, kHardMaxCacheBytes), max_inflight)) {
	if (!max_inflight || max_inflight > kMaxInflight)
		throw Error("invalid window read capacity");
	const auto count = std::min(max_inflight, kMaxWorkers);
	workers_.reserve(count);
	for (size_t i = 0; i < count; ++i)
		workers_.emplace_back(worker_loop, state_);
}

InflightWindowCoalescer::~InflightWindowCoalescer() noexcept {
	{
		std::lock_guard lock(state_->mu);
		state_->shutting_down = true;
	}
	for (auto& worker : workers_)
		worker.request_stop();
	state_->work_cv.notify_all();
	// jthread joins before the shared state is released.
}

void InflightWindowCoalescer::worker_loop(std::stop_token stop, std::shared_ptr<SharedState> state) {
	for (;;) {
		TaskItem item;
		bool skip;
		{
			std::unique_lock lock(state->mu);
			state->work_cv.wait(lock, stop, [&] { return state->shutting_down || !state->queue.empty(); });
			if (state->queue.empty())
				return;
			item = std::move(state->queue.front());
			state->queue.pop_front();
			skip = state->shutting_down || item.flight->abandoned;
		}

		auto& flight = *item.flight;
		std::shared_ptr<const v1::WindowInput> loaded;
		std::exception_ptr error;
		size_t serialized_bytes = 0;
		if (!skip) {
			std::stop_callback cancel(stop, [&] { flight.shared_stop.request_stop(); });
			try {
				if (!flight.shared_stop.stop_requested()) {
					loaded = std::make_shared<v1::WindowInput>(
					        item.loader(flight.shared_stop.get_token()));
					serialized_bytes = loaded->ByteSizeLong();
				}
			} catch (...) {
				error = std::current_exception();
			}
		}
		{
			std::lock_guard lock(state->mu);
			const auto it = state->inflight.find(item.key);
			if (it != state->inflight.end() && it->second == item.flight) {
				state->inflight.erase(it);
				if (loaded && !flight.abandoned) {
					try {
						state->insert_cache_locked(item.key, loaded, serialized_bytes);
					} catch (...) {
						error = std::current_exception();
					}
				}
			}
			--state->outstanding;
			flight.result = std::move(loaded);
			flight.error = error;
			flight.finished = true;
		}
		flight.cv.notify_all();
	}
}

void InflightWindowCoalescer::SharedState::insert_cache_locked(const WindowCacheKey& key,
                                                               std::shared_ptr<const v1::WindowInput> value,
                                                               size_t bytes) {
	if (shutting_down || !key.immutable_snapshot || !bytes || bytes > max_cache_bytes)
		return;
	while (!lru.empty() && (cached_bytes + bytes > max_cache_bytes || lru.size() >= kMaxCacheEntries)) {
		cached_bytes -= lru.back().bytes;
		cache.erase(lru.back().key);
		lru.pop_back();
	}
	lru.push_front(CachedEntry{.key = key, .value = std::move(value), .bytes = bytes});
	try {
		if (!cache.emplace(lru.front().key, lru.begin()).second)
			throw Error("duplicate window cache entry");
	} catch (...) {
		lru.pop_front();
		throw;
	}
	cached_bytes += bytes;
}

std::shared_ptr<const v1::WindowInput> InflightWindowCoalescer::load(const WindowCacheKey& key, std::stop_token stop,
                                                                     const Loader& loader) {
	if (stop.stop_requested())
		throw Error("window load cancelled before start");

	auto state = state_;
	std::shared_ptr<Flight> flight;
	std::unique_lock lock(state->mu);
	if (state->shutting_down)
		throw Error("window coalescer shutting down");
	if (key.immutable_snapshot && state->max_cache_bytes > 0) {
		if (const auto it = state->cache.find(key); it != state->cache.end()) {
			state->lru.splice(state->lru.begin(), state->lru, it->second);
			return it->second->value;
		}
	}
	if (const auto it = state->inflight.find(key); it != state->inflight.end()) {
		flight = it->second;
	} else {
		if (state->outstanding >= state->max_inflight)
			throw Error("window read capacity exhausted");
		flight = std::make_shared<Flight>();
		const auto inserted = state->inflight.emplace(key, flight).first;
		try {
			state->queue.push_back(TaskItem{.key = key, .flight = flight, .loader = loader});
		} catch (...) {
			state->inflight.erase(inserted);
			throw;
		}
		++state->outstanding;
		state->work_cv.notify_one();
	}
	++flight->active_waiters;
	const auto completed = flight->cv.wait(lock, stop, [&] { return flight->finished; });
	--flight->active_waiters;
	if (!completed) {
		if (!flight->active_waiters) {
			flight->abandoned = true;
			if (const auto it = state->inflight.find(key);
			    it != state->inflight.end() && it->second == flight)
				state->inflight.erase(it);
			lock.unlock();
			flight->shared_stop.request_stop();
		}
		throw Error("window load waiter cancelled");
	}
	if (flight->error)
		std::rethrow_exception(flight->error);
	if (!flight->result)
		throw Error("window load interrupted");
	return flight->result;
}

size_t InflightWindowCoalescer::cached_bytes() const {
	std::lock_guard lock(state_->mu);
	return state_->cached_bytes;
}

void InflightWindowCoalescer::clear() {
	std::lock_guard lock(state_->mu);
	state_->inflight.clear();
	state_->lru.clear();
	state_->cache.clear();
	state_->cached_bytes = 0;
}

}  // namespace etrace::causality
