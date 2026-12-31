#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>

#include "agent/plugin.h"
#include "agent/processor/symbol_cache.h"
#include "symbol/debuginfod.h"
#include "symbol/resolver.h"

namespace etrace::agent::symbolize {

struct Options {
	int process_cache = 4096;
	Duration process_ttl = 1min;
	int elf_cache = 512;
	int symbol_cache = 4096;
	// debuginfod is disabled unless urls are set: it sends build IDs of the
	// node's binaries to the listed servers.
	symbol::DebuginfodConfig debuginfod;

	void validate() const {
		if (symbol_cache < 0) {
			throw Error("symbol_cache must be >= 0");
		}
		debuginfod.validate();
	}
};

void decode_fields(config::Fields& f, Options& o);

// Processor resolves frame addresses to function and module names and
// drops the frames of the tracing machinery that captured the stack.
class Processor : public agent::Processor {
public:
	explicit Processor(std::unique_ptr<symbol::Resolver> r, std::unique_ptr<symbol::DebugFinder> d = nullptr,
	                   int symbol_cache_capacity = 4096);
	// from_options builds the resolver and, when debuginfod servers are
	// configured, its download workers; destroying the processor stops them.
	static std::unique_ptr<Processor> from_options(const Options& o, const Deps& deps);

	std::string name() const override { return "symbolize"; }
	void process(model::Batch& b) override;
	void invalidate_pid(uint32_t pid);
	void set_redact_epoch(uint64_t epoch) noexcept;
	size_t cached_symbols() const;

private:
	void resolve(uint32_t pid, model::Stack& st);
	symbol::Resolved resolve_user(uint32_t pid, uint64_t addr);
	static void label_gpu_interrupt(model::Hop& h);

	std::unique_ptr<symbol::DebugFinder> debuginfod_;
	std::unique_ptr<symbol::Resolver> r_;
	std::unique_ptr<BoundedSymbolCache> cache_;
	std::atomic<uint64_t> redact_epoch_{0};
};

}  // namespace etrace::agent::symbolize
