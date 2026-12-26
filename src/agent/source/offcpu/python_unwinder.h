#pragma once

#include <cstdint>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

#include "model/model.h"
#include "platform/log.h"
#include "platform/lru.h"
#include "unwind/cpython.h"

namespace etrace::agent::offcpu {

// PythonUnwinder discovers CPython 3.10-3.13 processes, populates the BPF
// py_tstates map with per-thread PyThreadState descriptors, and resolves
// interned PyCodeObject* stacks into model::Frame entries with an LRU cache.
class PythonUnwinder {
public:
	PythonUnwinder(std::string proc_root, uint32_t target_pid, int py_tstates_fd, int py_stacks_fd, int py_procs_fd,
	               log::Logger log);

	// Scans target or host Python processes and refreshes py_procs and py_tstates in BPF.
	void sync();

	// Resolves an interned py_stack_id from py_stacks into leaf-first frames.
	std::vector<model::Frame> resolve_stack(uint32_t tgid, uint64_t py_stack_id);

	// Direct userspace fallback for still-blocked threads when py_stack == 0.
	std::vector<model::Frame> unwind_live(uint32_t tgid, uint32_t tid);

private:
	struct CodeKey {
		uint32_t tgid = 0;
		uint64_t code = 0;
		bool operator==(const CodeKey&) const = default;
	};
	struct CodeKeyHash {
		size_t operator()(const CodeKey& k) const noexcept {
			return std::hash<uint64_t>{}((static_cast<uint64_t>(k.tgid) << 32) ^ k.code);
		}
	};

	void refresh_process(uint32_t pid);
	static model::Frame to_model_frame(const unwind::cpython::Frame& f);

	std::string proc_root_;
	uint32_t target_pid_ = 0;
	int py_tstates_fd_ = -1;
	int py_stacks_fd_ = -1;
	int py_procs_fd_ = -1;
	log::Logger log_;

	std::mutex mu_;
	std::unordered_map<uint32_t, unwind::cpython::RuntimeInfo> runtimes_;
	LruCache<CodeKey, model::Frame, CodeKeyHash> code_cache_;
};

}  // namespace etrace::agent::offcpu
