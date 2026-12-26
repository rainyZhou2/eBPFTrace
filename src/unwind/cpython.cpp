#include "unwind/cpython.h"

#include <sys/uio.h>

#include <algorithm>
#include <cctype>
#include <cstring>
#include <unordered_set>

namespace etrace::unwind::cpython {

bool ProcessMemoryReader::read(uint64_t addr, void* buf, size_t len) const {
	if (addr == 0 || len == 0) {
		return false;
	}
	iovec local{buf, len};
	iovec remote{reinterpret_cast<void*>(static_cast<uintptr_t>(addr)), len};
	ssize_t n = process_vm_readv(static_cast<pid_t>(pid_), &local, 1, &remote, 1, 0);
	return n == static_cast<ssize_t>(len);
}

std::optional<Layout> layout_for(PythonVersion version) {
	if (version.major != 3) {
		return std::nullopt;
	}
	// LP64 standard CPython layouts for 3.10..3.13.
	if (version.minor == 10) {
		Layout l;
		l.version = version;
		l.runtime_interpreters_head = 40;
		l.interp_tstate_head = 8;
		l.tstate_next = 8;
		l.tstate_native_tid = 176;
		l.frame_via_cframe = false;
		l.tstate_frame_or_cframe = 24;
		l.frame_previous = 24;
		l.frame_code = 32;
		l.code_filename = 104;
		l.code_name = 112;
		l.unicode_length = 16;
		l.unicode_state = 32;
		l.unicode_ascii_data = 48;
		return l;
	}
	if (version.minor == 11) {
		Layout l;
		l.version = version;
		l.runtime_interpreters_head = 40;
		l.interp_tstate_head = 8;
		l.tstate_next = 8;
		l.tstate_native_tid = 152;
		l.frame_via_cframe = true;
		l.tstate_frame_or_cframe = 56;
		l.cframe_current_frame = 8;
		l.frame_previous = 48;
		l.frame_code = 32;
		l.code_filename = 112;
		l.code_name = 128;
		l.unicode_length = 16;
		l.unicode_state = 32;
		l.unicode_ascii_data = 48;
		return l;
	}
	if (version.minor == 12) {
		Layout l;
		l.version = version;
		l.runtime_interpreters_head = 632;
		l.interp_tstate_head = 8;
		l.tstate_next = 8;
		l.tstate_native_tid = 152;
		l.frame_via_cframe = true;
		l.tstate_frame_or_cframe = 56;
		l.cframe_current_frame = 0;
		l.frame_previous = 40;
		l.frame_code = 0;
		l.code_filename = 112;
		l.code_name = 128;
		l.unicode_length = 16;
		l.unicode_state = 32;
		l.unicode_ascii_data = 40;
		return l;
	}
	if (version.minor == 13) {
		Layout l;
		l.version = version;
		l.runtime_interpreters_head = 640;
		l.interp_tstate_head = 8;
		l.tstate_next = 8;
		l.tstate_native_tid = 160;
		l.frame_via_cframe = false;
		l.tstate_frame_or_cframe = 72;
		l.frame_previous = 8;
		l.frame_code = 0;
		l.frame_code_tag_mask = 0x3ULL;
		l.code_filename = 112;
		l.code_name = 128;
		l.unicode_length = 16;
		l.unicode_state = 32;
		l.unicode_ascii_data = 40;
		return l;
	}
	return std::nullopt;
}

std::optional<PythonVersion> detect_version_from_path(std::string_view path) {
	// Matches ".../python3.12", ".../libpython3.11.so.1.0", etc.
	size_t pos = path.rfind("python3.");
	if (pos == std::string_view::npos) {
		return std::nullopt;
	}
	pos += 8;
	uint32_t minor = 0;
	size_t digits = 0;
	while (pos + digits < path.size() && std::isdigit(static_cast<unsigned char>(path[pos + digits]))) {
		minor = minor * 10 + static_cast<uint32_t>(path[pos + digits] - '0');
		++digits;
	}
	if (digits == 0) {
		return std::nullopt;
	}
	return PythonVersion{3, minor};
}

namespace {

bool read_u64(const MemoryReader& mem, uint64_t addr, uint64_t& out) {
	return mem.read(addr, &out, sizeof(out));
}

std::string read_py_ascii(const MemoryReader& mem, uint64_t obj, const Layout& l) {
	if (obj == 0) {
		return {};
	}
	uint64_t len = 0;
	uint32_t state = 0;
	if (!read_u64(mem, obj + l.unicode_length, len) || !mem.read(obj + l.unicode_state, &state, sizeof(state))) {
		return {};
	}
	// PyASCIIObject.state bitfields: kind (bits 2..4) == 1 (1-byte), compact (bit 5), ascii (bit 6).
	const bool compact_ascii = ((state >> 5) & 0x3u) == 0x3u;
	if (!compact_ascii || len == 0) {
		return {};
	}
	const size_t n = static_cast<size_t>(std::min<uint64_t>(len, kMaxStringBytes));
	std::string out(n, '\0');
	if (!mem.read(obj + l.unicode_ascii_data, out.data(), n)) {
		return {};
	}
	return out;
}

}  // namespace

std::vector<Frame> unwind_thread(const MemoryReader& mem, uint64_t py_runtime_addr, const Layout& layout, uint32_t tid,
                                 size_t max_frames) {
	if (py_runtime_addr == 0 || tid == 0 || max_frames == 0) {
		return {};
	}
	uint64_t interp = 0;
	if (!read_u64(mem, py_runtime_addr + layout.runtime_interpreters_head, interp) || interp == 0) {
		return {};
	}

	uint64_t tstate = 0;
	if (!read_u64(mem, interp + layout.interp_tstate_head, tstate)) {
		return {};
	}

	uint64_t matched_tstate = 0;
	std::unordered_set<uint64_t> seen_tstates;
	for (size_t i = 0; i < 4096 && tstate != 0; ++i) {
		if (!seen_tstates.insert(tstate).second) {
			break;
		}
		uint64_t native_tid = 0;
		if (read_u64(mem, tstate + layout.tstate_native_tid, native_tid) &&
		    static_cast<uint32_t>(native_tid) == tid) {
			matched_tstate = tstate;
			break;
		}
		if (!read_u64(mem, tstate + layout.tstate_next, tstate)) {
			break;
		}
	}
	if (matched_tstate == 0) {
		return {};
	}

	uint64_t frame = 0;
	if (layout.frame_via_cframe) {
		uint64_t cframe = 0;
		if (!read_u64(mem, matched_tstate + layout.tstate_frame_or_cframe, cframe) || cframe == 0) {
			return {};
		}
		if (!read_u64(mem, cframe + layout.cframe_current_frame, frame)) {
			return {};
		}
	} else {
		if (!read_u64(mem, matched_tstate + layout.tstate_frame_or_cframe, frame)) {
			return {};
		}
	}

	std::vector<Frame> out;
	const size_t limit = std::min(max_frames, kMaxFrames);
	std::unordered_set<uint64_t> seen_frames;
	while (frame != 0 && out.size() < limit) {
		if (!seen_frames.insert(frame).second) {
			break;
		}
		uint64_t code = 0;
		uint64_t prev = 0;
		if (!read_u64(mem, frame + layout.frame_code, code) ||
		    !read_u64(mem, frame + layout.frame_previous, prev)) {
			break;
		}
		code &= ~layout.frame_code_tag_mask;
		if (code != 0) {
			uint64_t name_obj = 0;
			uint64_t file_obj = 0;
			read_u64(mem, code + layout.code_name, name_obj);
			read_u64(mem, code + layout.code_filename, file_obj);
			std::string fn = read_py_ascii(mem, name_obj, layout);
			std::string file = read_py_ascii(mem, file_obj, layout);
			if (!fn.empty()) {
				out.push_back(Frame{std::move(fn), std::move(file)});
			}
		}
		frame = prev;
	}
	return out;
}

}  // namespace etrace::unwind::cpython
