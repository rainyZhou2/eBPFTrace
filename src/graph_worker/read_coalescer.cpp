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

InflightWindowCoalescer::InflightWindowCoalescer(size_t max_cache_bytes, size_t max_workers)
    : state_(std::make_shared<SharedState>(std::min(max_cache_bytes, kHardMaxCacheBytes))) {
	const size_t count = std::clamp<size_t>(max_workers, 1, kMaxWorkers);
	workers_.reserve(count);
	for (size_t i = 0; i < count; ++i)
		workers_.emplace_back(worker_loop, state_);
}

InflightWindowCoalescer::~InflightWindowCoalescer() noexcept {
	try {
		if (!state_)
			return;
		std::vector<std::shared_ptr<Flight>> running;
		{
			std::lock_guard lock(state_->mu);
			state_->shutting_down = true;
			running.reserve(state_->inflight.size() + state_->queue.size());
			for (const auto& [_, flight] : state_->inflight)
				running.push_back(flight);
			for (const auto& item : state_->queue)
				running.push_back(item.flight);
		}
		for (const auto& flight : running)
			flight->shared_stop.request_stop();
		state_->work_cv.notify_all();
		for (auto& worker : workers_) {
			if (worker.joinable())
				worker.join();
		}
	} catch (...) {
	}
}

void InflightWindowCoalescer::worker_loop(std::shared_ptr<SharedState> state) {
	for (;;) {
		TaskItem item;
		{
			std::unique_lock lock(state->mu);
			state->work_cv.wait(lock, [&] { return state->shutting_down || !state->queue.empty(); });
			if (state->queue.empty())
				return;
			item = std::move(state->queue.front());
			state->queue.pop_front();
		}

		std::shared_ptr<const v1::WindowInput> loaded;
		std::exception_ptr err;
		size_t serialized_bytes = 0;
		bool skipped = false;
		{
			std::lock_guard flock(item.flight->mu);
			skipped = item.flight->abandoned || item.flight->shared_stop.stop_requested();
		}
		if (skipped) {
			err = std::make_exception_ptr(Error("window load abandoned"));
		} else {
			try {
				auto out = std::make_shared<v1::WindowInput>(
				        item.loader(item.flight->shared_stop.get_token()));
				serialized_bytes = out->ByteSizeLong();
				loaded = std::move(out);
			} catch (...) {
				err = std::current_exception();
			}
		}

		bool allow_cache = false;
		{
			std::lock_guard flock(item.flight->mu);
			allow_cache = !item.flight->abandoned && !item.flight->shared_stop.stop_requested();
			item.flight->result = loaded;
			item.flight->error = err;
			item.flight->finished = true;
		}
		{
			std::lock_guard lock(state->mu);
			if (const auto it = state->inflight.find(item.key);
			    it != state->inflight.end() && it->second == item.flight) {
				state->inflight.erase(it);
			}
			if (loaded && !err && allow_cache)
				state->insert_cache_locked(item.key, std::move(loaded), serialized_bytes);
		}
		item.flight->cv.notify_all();
	}
}

void InflightWindowCoalescer::SharedState::insert_cache_locked(const WindowCacheKey& key,
                                                               std::shared_ptr<const v1::WindowInput> value,
                                                               size_t bytes) {
	if (shutting_down || !key.immutable_snapshot || max_cache_bytes == 0 || bytes > max_cache_bytes)
		return;
	if (const auto it = cache.find(key); it != cache.end()) {
		cached_bytes -= it->second->bytes;
		lru.erase(it->second);
		cache.erase(it);
	}
	while (!lru.empty() && cached_bytes + bytes > max_cache_bytes) {
		cached_bytes -= lru.back().bytes;
		cache.erase(lru.back().key);
		lru.pop_back();
	}
	lru.push_front(CachedEntry{.key = key, .value = std::move(value), .bytes = bytes});
	cache.emplace(lru.front().key, lru.begin());
	cached_bytes += bytes;
}

std::shared_ptr<const v1::WindowInput> InflightWindowCoalescer::load(const WindowCacheKey& key, std::stop_token stop,
                                                                     const Loader& loader) {
	if (stop.stop_requested())
		throw Error("window load cancelled before start");

	auto state = state_;
	std::shared_ptr<Flight> flight;
	bool is_leader = false;
	{
		std::lock_guard lock(state->mu);
		if (state->shutting_down)
			throw Error("window coalescer shutting down");
		if (key.immutable_snapshot && state->max_cache_bytes > 0) {
			if (const auto it = state->cache.find(key); it != state->cache.end()) {
				state->lru.splice(state->lru.begin(), state->lru, it->second);
				return it->second->value;
			}
		}
		if (const auto it = state->inflight.find(key); it != state->inflight.end()) {
			auto existing = it->second;
			std::lock_guard flock(existing->mu);
			if (!existing->finished && !existing->abandoned && !existing->shared_stop.stop_requested()) {
				++existing->active_waiters;
				flight = std::move(existing);
			} else {
				state->inflight.erase(it);
			}
		}
		if (!flight) {
			flight = std::make_shared<Flight>();
			flight->active_waiters = 1;
			state->inflight.emplace(key, flight);
			state->queue.push_back(TaskItem{.key = key, .flight = flight, .loader = loader});
			is_leader = true;
		}
	}

	if (is_leader)
		state->work_cv.notify_one();

	bool waiter_cancelled = false;
	std::stop_callback on_cancel(stop, [&]() {
		bool should_abandon = false;
		{
			std::lock_guard flock(flight->mu);
			waiter_cancelled = true;
			if (flight->active_waiters > 0) {
				--flight->active_waiters;
				if (flight->active_waiters == 0 && !flight->finished) {
					flight->abandoned = true;
					should_abandon = true;
				}
			}
		}
		if (should_abandon) {
			flight->shared_stop.request_stop();
			std::lock_guard lock(state->mu);
			if (const auto it = state->inflight.find(key);
			    it != state->inflight.end() && it->second == flight) {
				state->inflight.erase(it);
			}
		}
		flight->cv.notify_all();
	});

	std::unique_lock flock(flight->mu);
	flight->cv.wait(flock, [&] { return flight->finished || waiter_cancelled; });
	if (waiter_cancelled && !flight->finished)
		throw Error("window load waiter cancelled");
	if (!waiter_cancelled && flight->active_waiters > 0)
		--flight->active_waiters;
	if (flight->error)
		std::rethrow_exception(flight->error);
	return flight->result;
}

size_t InflightWindowCoalescer::cached_bytes() const {
	std::lock_guard lock(state_->mu);
	return state_->cached_bytes;
}

void InflightWindowCoalescer::clear() {
	std::lock_guard lock(state_->mu);
	state_->lru.clear();
	state_->cache.clear();
	state_->cached_bytes = 0;
}

}  // namespace etrace::causality
