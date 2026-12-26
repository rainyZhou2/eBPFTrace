#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <vector>

namespace etrace::unwind::cpython {

inline constexpr size_t kMaxFrames = 64;
inline constexpr size_t kMaxStringBytes = 256;

struct PythonVersion {
	uint32_t major = 0;
	uint32_t minor = 0;
	bool operator==(const PythonVersion&) const = default;
};

// Offsets of CPython interpreter structures for out-of-process unwinding
// (CPython 3.10 through 3.13, x86-64 and arm64 LP64 ABI).
struct Layout {
	PythonVersion version;
	size_t runtime_interpreters_head = 0;
	size_t interp_tstate_head = 0;
	size_t tstate_next = 0;
	size_t tstate_native_tid = 0;
	// 3.11+ stores current_frame either via cframe pointer (3.11/3.12) or directly (3.13).
	bool frame_via_cframe = false;
	size_t tstate_frame_or_cframe = 0;
	size_t cframe_current_frame = 0;
	size_t frame_previous = 0;
	size_t frame_code = 0;
	// 3.13 tags PyCodeObject* in f_executable with low bits.
	uint64_t frame_code_tag_mask = 0;
	size_t code_filename = 0;
	size_t code_name = 0;
	size_t unicode_length = 0;
	size_t unicode_state = 0;
	size_t unicode_ascii_data = 0;
};

struct Frame {
	std::string function;
	std::string filename;
};

class MemoryReader {
public:
	virtual ~MemoryReader() = default;
	virtual bool read(uint64_t addr, void* buf, size_t len) const = 0;
};

// Reads target process memory using process_vm_readv(2) without ptrace stop.
class ProcessMemoryReader final : public MemoryReader {
public:
	explicit ProcessMemoryReader(uint32_t pid) : pid_(pid) {}
	bool read(uint64_t addr, void* buf, size_t len) const override;

private:
	uint32_t pid_;
};

std::optional<Layout> layout_for(PythonVersion version);
std::optional<PythonVersion> detect_version_from_path(std::string_view path);

// Walks the CPython interpreter frame chain for native thread `tid` starting
// from the address of `_PyRuntime` in the target process. Returns leaf-first
// Python frames, or an empty vector if the thread has no active Python frames.
std::vector<Frame> unwind_thread(const MemoryReader& mem, uint64_t py_runtime_addr, const Layout& layout, uint32_t tid,
                                 size_t max_frames = kMaxFrames);

}  // namespace etrace::unwind::cpython
