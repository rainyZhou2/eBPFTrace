#pragma once

#include <cstddef>
#include <cstdint>
#include <list>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <unordered_set>

#include "symbol/resolver.h"

namespace etrace::agent::symbolize {

struct ProcessSymbolScope {
	uint32_t pid = 0;
	uint64_t exec_generation = 0;
	uint64_t mapping_generation = 0;
	uint64_t redact_epoch = 0;
	bool operator==(const ProcessSymbolScope&) const = default;
};

struct SymbolCacheKey {
	std::string build_id;
	uint64_t mapping_generation = 0;
	uint64_t module_offset = 0;
	uint32_t options_flags = 0;
	bool operator==(const SymbolCacheKey&) const = default;
};

struct SymbolCacheKeyHash {
	size_t operator()(const SymbolCacheKey& key) const noexcept;
};

class BoundedSymbolCache {
public:
	explicit BoundedSymbolCache(size_t capacity = 4096);

	std::optional<symbol::Resolved> lookup(const ProcessSymbolScope& scope, const SymbolCacheKey& key);
	void put(const ProcessSymbolScope& scope, const SymbolCacheKey& key, symbol::Resolved value);
	void invalidate_pid(uint32_t pid);
	size_t size() const;

private:
	struct Entry {
		SymbolCacheKey key;
		symbol::Resolved resolved;
		uint64_t redact_epoch = 0;
		std::unordered_set<uint32_t> pids;
	};

	bool verify_or_invalidate_locked(const ProcessSymbolScope& scope, bool update_on_change);
	void evict_pid_entries_locked(uint32_t pid);
	void detach_entry_pids_locked(const Entry& entry);

	size_t capacity_;
	mutable std::mutex mu_;
	std::list<Entry> lru_;
	std::unordered_map<SymbolCacheKey, std::list<Entry>::iterator, SymbolCacheKeyHash> entries_;
	std::unordered_map<uint32_t, ProcessSymbolScope> scopes_;
	std::unordered_map<uint32_t, size_t> pid_entry_counts_;
};

}  // namespace etrace::agent::symbolize
