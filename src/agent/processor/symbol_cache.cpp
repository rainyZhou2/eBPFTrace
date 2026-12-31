#include "agent/processor/symbol_cache.h"

#include <algorithm>
#include <functional>

namespace etrace::agent::symbolize {

size_t SymbolCacheKeyHash::operator()(const SymbolCacheKey& key) const noexcept {
	size_t h = std::hash<std::string>{}(key.build_id);
	auto combine = [&h](uint64_t v) {
		h ^= std::hash<uint64_t>{}(v) + 0x9e3779b97f4a7c15ULL + (h << 6) + (h >> 2);
	};
	combine(key.mapping_generation);
	combine(key.module_offset);
	combine(key.options_flags);
	return h;
}

BoundedSymbolCache::BoundedSymbolCache(size_t capacity) : capacity_(std::max<size_t>(1, capacity)) {}

void BoundedSymbolCache::detach_entry_pids_locked(const Entry& entry) {
	for (uint32_t pid : entry.pids) {
		if (const auto cit = pid_entry_counts_.find(pid); cit != pid_entry_counts_.end()) {
			if (cit->second <= 1) {
				pid_entry_counts_.erase(cit);
				scopes_.erase(pid);
			} else {
				--cit->second;
			}
		}
	}
}

bool BoundedSymbolCache::verify_or_invalidate_locked(const ProcessSymbolScope& scope, bool update_on_change) {
	if (scope.pid == 0)
		return false;
	const auto it = scopes_.find(scope.pid);
	if (it == scopes_.end()) {
		if (update_on_change)
			scopes_.emplace(scope.pid, scope);
		return update_on_change;
	}
	if (it->second == scope)
		return true;
	evict_pid_entries_locked(scope.pid);
	if (update_on_change) {
		scopes_[scope.pid] = scope;
		return true;
	}
	scopes_.erase(scope.pid);
	return false;
}

void BoundedSymbolCache::evict_pid_entries_locked(uint32_t pid) {
	for (auto it = lru_.begin(); it != lru_.end();) {
		if (it->pids.erase(pid) > 0) {
			if (const auto cit = pid_entry_counts_.find(pid); cit != pid_entry_counts_.end()) {
				if (cit->second <= 1)
					pid_entry_counts_.erase(cit);
				else
					--cit->second;
			}
		}
		if (it->pids.empty()) {
			entries_.erase(it->key);
			it = lru_.erase(it);
		} else {
			++it;
		}
	}
}

std::optional<symbol::Resolved> BoundedSymbolCache::lookup(const ProcessSymbolScope& scope, const SymbolCacheKey& key) {
	std::lock_guard lock(mu_);
	if (key.build_id.empty() || key.mapping_generation != scope.mapping_generation)
		return std::nullopt;
	if (!verify_or_invalidate_locked(scope, false))
		return std::nullopt;
	const auto it = entries_.find(key);
	if (it == entries_.end())
		return std::nullopt;
	if (it->second->redact_epoch != scope.redact_epoch || !it->second->pids.contains(scope.pid))
		return std::nullopt;
	lru_.splice(lru_.begin(), lru_, it->second);
	return it->second->resolved;
}

void BoundedSymbolCache::put(const ProcessSymbolScope& scope, const SymbolCacheKey& key, symbol::Resolved value) {
	std::lock_guard lock(mu_);
	if (key.build_id.empty() || key.mapping_generation != scope.mapping_generation || scope.pid == 0)
		return;
	verify_or_invalidate_locked(scope, true);
	if (const auto it = entries_.find(key); it != entries_.end()) {
		if (it->second->redact_epoch != scope.redact_epoch) {
			detach_entry_pids_locked(*it->second);
			it->second->pids.clear();
			scopes_[scope.pid] = scope;
		}
		it->second->resolved = std::move(value);
		it->second->redact_epoch = scope.redact_epoch;
		if (it->second->pids.insert(scope.pid).second)
			++pid_entry_counts_[scope.pid];
		lru_.splice(lru_.begin(), lru_, it->second);
		return;
	}
	lru_.push_front(Entry{
	        .key = key,
	        .resolved = std::move(value),
	        .redact_epoch = scope.redact_epoch,
	        .pids = {scope.pid},
	});
	++pid_entry_counts_[scope.pid];
	entries_.emplace(lru_.front().key, lru_.begin());
	while (lru_.size() > capacity_) {
		detach_entry_pids_locked(lru_.back());
		entries_.erase(lru_.back().key);
		lru_.pop_back();
	}
}

void BoundedSymbolCache::invalidate_pid(uint32_t pid) {
	std::lock_guard lock(mu_);
	evict_pid_entries_locked(pid);
	pid_entry_counts_.erase(pid);
	scopes_.erase(pid);
}

size_t BoundedSymbolCache::size() const {
	std::lock_guard lock(mu_);
	return lru_.size();
}

}  // namespace etrace::agent::symbolize
