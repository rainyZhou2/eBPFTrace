#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace etrace::unwind::cpython {

inline constexpr size_t kMaxFrames = 64;
inline constexpr size_t kMaxStringBytes = 256;
inline constexpr size_t kMaxBpfFrames = 32;
inline constexpr uint8_t kFrameOwnedByCStack = 3;
inline constexpr std::string_view kDebugCookie = "xdebugpy";

#if defined(__aarch64__)
inline constexpr uint16_t kGlibcPthreadTidOffset = 208;
#else
inline constexpr uint16_t kGlibcPthreadTidOffset = 720;
#endif

struct PythonVersion {
	uint32_t major = 0;
	uint32_t minor = 0;
	bool operator==(const PythonVersion&) const = default;
};

// Offsets of CPython interpreter structures for out-of-process unwinding
// (CPython 3.10 through 3.13+, x86-64 and arm64 LP64 ABI).
struct Layout {
	PythonVersion version;
	size_t runtime_interpreters_head = 0;
	size_t interp_tstate_head = 0;
	size_t tstate_next = 0;
	size_t tstate_native_tid = 0;
	// 3.11+ stores current_frame either via cframe pointer (3.11/3.12) or directly (3.13+).
	bool frame_via_cframe = false;
	size_t tstate_frame_or_cframe = 0;
	size_t cframe_current_frame = 0;
	size_t frame_previous = 0;
	size_t frame_code = 0;
	// Non-zero when _PyInterpreterFrame::owner should be checked to skip C-stack shims.
	size_t frame_owner = 0;
	// 3.13+ tags PyCodeObject* in f_executable with low bits.
	uint64_t frame_code_tag_mask = 0;
	size_t code_filename = 0;
	size_t code_name = 0;
	size_t unicode_length = 0;
	size_t unicode_state = 0;
	size_t unicode_ascii_data = 0;
	bool free_threaded = false;
	bool from_debug_offsets = false;
};

struct Frame {
	std::string function;
	std::string filename;
};

struct RuntimeInfo {
	uint64_t runtime_addr = 0;
	Layout layout;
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

// Parses CPython 3.13+ self-describing _Py_DebugOffsets header at _PyRuntime + 0.
// Supports standard GIL, custom/conda, and free-threaded (--disable-gil) builds.
std::optional<Layout> read_debug_offsets(const MemoryReader& mem, uint64_t py_runtime_addr);

// Inspects /proc/<pid>/maps and the mapped python/libpython ELF to find the
// runtime virtual address of `_PyRuntime` and its CPython version layout.
std::optional<RuntimeInfo> locate_runtime(const std::string& proc_root, uint32_t pid);

// Enumerates active (native_tid, PyThreadState*) pairs for a Python process.
std::vector<std::pair<uint32_t, uint64_t>> enumerate_thread_states(const MemoryReader& mem, uint64_t py_runtime_addr,
                                                                   const Layout& layout);

// Resolves a single PyCodeObject* address into (co_name, co_filename).
std::optional<Frame> resolve_code_object(const MemoryReader& mem, uint64_t code_addr, const Layout& layout);

// Normalizes AI compiler frames (TorchDynamo resumptions, torch.fx GraphModule,
// TorchInductor generated wrappers, and Triton JIT kernel launchers).
Frame normalize_frame(Frame frame);

// Walks the CPython interpreter frame chain for native thread `tid` starting
// from the address of `_PyRuntime` in the target process. Returns leaf-first
// Python frames, or an empty vector if the thread has no active Python frames.
std::vector<Frame> unwind_thread(const MemoryReader& mem, uint64_t py_runtime_addr, const Layout& layout, uint32_t tid,
                                 size_t max_frames = kMaxFrames);

// Returns true if `function` is a CPython interpreter evaluation frame where
// Python frames should be spliced into a native stack.
bool is_eval_frame(std::string_view function);

// Returns true if `(function, module)` is a CPython call entry point usable as
// a fallback splice anchor when the eval frame is inlined or FP-elided.
bool is_cpython_entry_frame(std::string_view function, std::string_view module);

}  // namespace etrace::unwind::cpython
