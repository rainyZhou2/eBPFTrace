#include "unwind/cpython.h"

#include <sys/uio.h>

#include <algorithm>
#include <cctype>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <sstream>
#include <unordered_set>

#include "symbol/elf.h"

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
		l.interp_tstate_head = 16;
		l.tstate_next = 8;
		l.tstate_native_tid = 160;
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
		l.runtime_interpreters_head = 40;
		l.interp_tstate_head = 72;
		l.tstate_next = 8;
		l.tstate_native_tid = 144;
		l.frame_via_cframe = true;
		l.tstate_frame_or_cframe = 56;
		l.cframe_current_frame = 0;
		l.frame_previous = 8;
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
		l.runtime_interpreters_head = 632;
		l.interp_tstate_head = 7344;
		l.tstate_next = 8;
		l.tstate_native_tid = 160;
		l.frame_via_cframe = false;
		l.tstate_frame_or_cframe = 72;
		l.frame_previous = 8;
		l.frame_code = 0;
		l.frame_owner = 70;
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

std::optional<Layout> read_debug_offsets(const MemoryReader& mem, uint64_t py_runtime_addr) {
	if (py_runtime_addr == 0) {
		return std::nullopt;
	}
	// _Py_DebugOffsets occupies the prefix of _PyRuntime in CPython 3.13+.
	// Reading the first 71 uint64_t slots covers up to unicode_object.asciiobject_size.
	uint64_t raw[71] = {};
	if (!mem.read(py_runtime_addr, raw, sizeof(raw))) {
		return std::nullopt;
	}
	if (std::memcmp(&raw[0], kDebugCookie.data(), kDebugCookie.size()) != 0) {
		return std::nullopt;
	}
	const uint64_t ver_hex = raw[1];
	const auto major = static_cast<uint32_t>((ver_hex >> 24) & 0xffULL);
	const auto minor = static_cast<uint32_t>((ver_hex >> 16) & 0xffULL);
	if (major != 3 || minor < 13 || raw[2] > 1) {
		return std::nullopt;
	}

	Layout l;
	l.version = {major, minor};
	l.free_threaded = (raw[2] != 0);
	l.from_debug_offsets = true;
	l.runtime_interpreters_head = static_cast<size_t>(raw[5]);
	l.interp_tstate_head = static_cast<size_t>(raw[9]);
	l.tstate_next = static_cast<size_t>(raw[21]);
	l.frame_via_cframe = false;
	l.tstate_frame_or_cframe = static_cast<size_t>(raw[23]);
	l.tstate_native_tid = static_cast<size_t>(raw[25]);
	l.frame_previous = static_cast<size_t>(raw[29]);
	l.frame_code = static_cast<size_t>(raw[30]);
	l.frame_owner = static_cast<size_t>(raw[33]);
	l.frame_code_tag_mask = 0x3ULL;
	l.code_filename = static_cast<size_t>(raw[35]);
	l.code_name = static_cast<size_t>(raw[37] != 0 ? raw[37] : raw[36]);

	const uint64_t pyobj_sz = raw[44];
	if (minor == 13 && raw[69] > 0 && raw[69] < raw[68] && raw[68] < raw[70] && raw[70] <= 128) {
		l.unicode_length = static_cast<size_t>(raw[69]);
		l.unicode_state = static_cast<size_t>(raw[68]);
		l.unicode_ascii_data = static_cast<size_t>(raw[70]);
	} else if (pyobj_sz >= 16 && pyobj_sz <= 64) {
		l.unicode_length = static_cast<size_t>(pyobj_sz);
		l.unicode_state = static_cast<size_t>(pyobj_sz + 16);
		l.unicode_ascii_data = static_cast<size_t>(pyobj_sz + 24);
	} else {
		return std::nullopt;
	}

	if (l.runtime_interpreters_head == 0 || l.runtime_interpreters_head >= 65536 || l.interp_tstate_head == 0 ||
	    l.interp_tstate_head >= 65536 || l.tstate_next >= 4096 || l.tstate_frame_or_cframe == 0 ||
	    l.tstate_frame_or_cframe >= 4096 || l.tstate_native_tid == 0 || l.tstate_native_tid >= 4096 ||
	    l.frame_previous >= 512 || l.frame_code >= 512 || l.frame_owner >= 512 || l.code_filename == 0 ||
	    l.code_filename >= 1024 || l.code_name == 0 || l.code_name >= 1024) {
		return std::nullopt;
	}
	return l;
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

uint32_t read_tstate_tid(const MemoryReader& mem, uint64_t tstate, const Layout& layout) {
	uint64_t raw = 0;
	if (!read_u64(mem, tstate + layout.tstate_native_tid, raw) || raw == 0) {
		return 0;
	}
	if (raw <= UINT32_MAX) {
		return static_cast<uint32_t>(raw);
	}
	// CPython 3.10 stores pthread_t (glibc struct pthread*) at thread_id;
	// native_thread_id was added to PyThreadState in 3.11. Dereference
	// glibc struct pthread::tid (offset 720 on x86_64, 208 on aarch64).
	uint32_t pt_tid = 0;
	if (mem.read(raw + kGlibcPthreadTidOffset, &pt_tid, sizeof(pt_tid)) && pt_tid > 0 &&
	    pt_tid <= static_cast<uint32_t>(INT32_MAX)) {
		return pt_tid;
	}
	return 0;
}

std::string read_py_string(const MemoryReader& mem, uint64_t obj, const Layout& l) {
	if (obj == 0) {
		return {};
	}
	uint64_t len = 0;
	uint32_t state = 0;
	if (!read_u64(mem, obj + l.unicode_length, len) || !mem.read(obj + l.unicode_state, &state, sizeof(state)) ||
	    len == 0 || len > 4096) {
		return {};
	}
	// PyASCIIObject.state bitfields: kind (bits 2..4), compact (bit 5), ascii (bit 6).
	const uint32_t kind = (state >> 2) & 0x7u;
	const bool compact = ((state >> 5) & 0x1u) != 0;
	const bool ascii = ((state >> 6) & 0x1u) != 0;
	if (!compact) {
		return {};
	}
	if (ascii) {
		const size_t n = static_cast<size_t>(std::min<uint64_t>(len, kMaxStringBytes));
		std::string out(n, '\0');
		if (!mem.read(obj + l.unicode_ascii_data, out.data(), n)) {
			return {};
		}
		return out;
	}
	// Non-ASCII compact PyCompactUnicodeObject: prefer cached UTF-8 pointer if populated.
	uint64_t utf8_len = 0;
	uint64_t utf8_ptr = 0;
	if (read_u64(mem, obj + l.unicode_ascii_data, utf8_len) &&
	    read_u64(mem, obj + l.unicode_ascii_data + 8, utf8_ptr) && utf8_ptr != 0 && utf8_len > 0 &&
	    utf8_len <= 8192) {
		const size_t n = static_cast<size_t>(std::min<uint64_t>(utf8_len, kMaxStringBytes));
		std::string out(n, '\0');
		if (mem.read(utf8_ptr, out.data(), n)) {
			return out;
		}
	}
	// Fallback for uncached 1-byte Latin-1 compact strings.
	if (kind == 1u) {
		const size_t compact_hdr = l.unicode_ascii_data + (l.version.minor <= 11 ? 24u : 16u);
		const size_t raw_n = static_cast<size_t>(std::min<uint64_t>(len, kMaxStringBytes / 2));
		std::string latin1(raw_n, '\0');
		if (!mem.read(obj + compact_hdr, latin1.data(), raw_n)) {
			return {};
		}
		std::string out;
		out.reserve(raw_n);
		for (unsigned char c : latin1) {
			if (c < 0x80u) {
				out.push_back(static_cast<char>(c));
			} else {
				out.push_back(static_cast<char>(0xc0u | (c >> 6)));
				out.push_back(static_cast<char>(0x80u | (c & 0x3fu)));
			}
		}
		return out;
	}
	return {};
}

std::optional<uint64_t> find_py_runtime_vaddr(symbol::ElfFile& elf) {
	// CPython 3.13+ places _PyRuntime in a dedicated `.PyRuntime` ELF section
	// that survives symbol stripping.
	if (const auto* sec = elf.section(".PyRuntime"); sec && sec->addr != 0) {
		return sec->addr;
	}
	for (uint32_t kind : {symbol::kShtDynsym, symbol::kShtSymtab}) {
		for (const auto& sym : elf.symbols(kind)) {
			if (sym.name == "_PyRuntime" && sym.value != 0) {
				return sym.value;
			}
		}
	}
	return std::nullopt;
}

bool may_contain_py_runtime(std::string_view path) {
	auto slash = path.rfind('/');
	std::string_view base = slash == std::string_view::npos ? path : path.substr(slash + 1);
	return base == "python" || base == "python3" || base.starts_with("python3.") || base.starts_with("libpython3");
}

std::optional<uint64_t> compute_bias(symbol::ElfFile& elf, uint64_t map_start, uint64_t map_file_offset) {
	for (const auto& p : elf.progs()) {
		if (p.type != symbol::kPtLoad) {
			continue;
		}
		if (map_file_offset >= p.offset && map_file_offset < p.offset + p.filesz) {
			return map_start - (p.vaddr + (map_file_offset - p.offset));
		}
	}
	return std::nullopt;
}

}  // namespace

std::optional<RuntimeInfo> locate_runtime(const std::string& proc_root, uint32_t pid) {
	if (pid == 0) {
		return std::nullopt;
	}
	const auto base = std::filesystem::path(proc_root) / std::to_string(pid);
	std::ifstream maps(base / "maps");
	if (!maps) {
		return std::nullopt;
	}
	std::unordered_set<std::string> tried;
	std::string line;
	for (size_t lines = 0; lines < 16384 && std::getline(maps, line); ++lines) {
		auto slash = line.find('/');
		if (slash == std::string::npos) {
			continue;
		}
		std::string path = line.substr(slash);
		if (path.ends_with(" (deleted)")) {
			continue;
		}
		auto ver = detect_version_from_path(path);
		if (!ver && !may_contain_py_runtime(path)) {
			continue;
		}
		std::optional<Layout> fallback_layout;
		if (ver) {
			fallback_layout = layout_for(*ver);
			if (!fallback_layout && ver->major == 3 && ver->minor < 13) {
				continue;
			}
		}
		if (!tried.insert(path).second) {
			continue;
		}
		uint64_t start = 0, end = 0, file_off = 0;
		char perms[8] = {};
		if (std::sscanf(line.c_str(), "%lx-%lx %7s %lx", &start, &end, perms, &file_off) != 4) {
			continue;
		}
		std::filesystem::path rel(path);
		if (std::ranges::find(rel, "..") != rel.end()) {
			continue;
		}
		auto resolve_elf = [&](const std::string& elf_path) -> std::optional<RuntimeInfo> {
			auto elf = symbol::ElfFile::open(elf_path);
			auto sym_vaddr = find_py_runtime_vaddr(*elf);
			auto bias = compute_bias(*elf, start, file_off);
			if (!sym_vaddr || !bias) {
				return std::nullopt;
			}
			const uint64_t runtime_addr = *bias + *sym_vaddr;
			ProcessMemoryReader mem(pid);
			if (auto dyn = read_debug_offsets(mem, runtime_addr)) {
				return RuntimeInfo{runtime_addr, *dyn};
			}
			if (fallback_layout) {
				return RuntimeInfo{runtime_addr, *fallback_layout};
			}
			return std::nullopt;
		};
		std::string open_path = (base / "root" / rel.relative_path()).string();
		try {
			if (auto info = resolve_elf(open_path)) {
				return info;
			}
		} catch (const Error&) {
			try {
				if (auto info = resolve_elf(path)) {
					return info;
				}
			} catch (const Error&) {
				continue;
			}
		}
	}
	return std::nullopt;
}

std::vector<std::pair<uint32_t, uint64_t>> enumerate_thread_states(const MemoryReader& mem, uint64_t py_runtime_addr,
                                                                   const Layout& layout) {
	std::vector<std::pair<uint32_t, uint64_t>> out;
	if (py_runtime_addr == 0) {
		return out;
	}
	uint64_t interp = 0;
	if (!read_u64(mem, py_runtime_addr + layout.runtime_interpreters_head, interp) || interp == 0) {
		return out;
	}
	uint64_t tstate = 0;
	if (!read_u64(mem, interp + layout.interp_tstate_head, tstate)) {
		return out;
	}
	std::unordered_set<uint64_t> seen;
	for (size_t i = 0; i < 4096 && tstate != 0; ++i) {
		if (!seen.insert(tstate).second) {
			break;
		}
		if (uint32_t native_tid = read_tstate_tid(mem, tstate, layout); native_tid != 0) {
			out.emplace_back(native_tid, tstate);
		}
		if (!read_u64(mem, tstate + layout.tstate_next, tstate)) {
			break;
		}
	}
	return out;
}

std::optional<Frame> resolve_code_object(const MemoryReader& mem, uint64_t code_addr, const Layout& layout) {
	if (code_addr == 0) {
		return std::nullopt;
	}
	uint64_t name_obj = 0;
	uint64_t file_obj = 0;
	read_u64(mem, code_addr + layout.code_name, name_obj);
	read_u64(mem, code_addr + layout.code_filename, file_obj);
	std::string fn = read_py_string(mem, name_obj, layout);
	if (fn.empty()) {
		return std::nullopt;
	}
	std::string file = read_py_string(mem, file_obj, layout);
	return Frame{std::move(fn), std::move(file)};
}

Frame normalize_frame(Frame f) {
	constexpr std::string_view kDynamoPrefix = "torch_dynamo_resume_in_";
	if (f.function.starts_with(kDynamoPrefix)) {
		std::string_view rest = std::string_view(f.function).substr(kDynamoPrefix.size());
		auto at = rest.rfind("_at_");
		if (at != std::string_view::npos && at > 0 && at + 4 < rest.size()) {
			std::string_view line = rest.substr(at + 4);
			const bool digits = std::ranges::all_of(
			        line, [](char c) { return std::isdigit(static_cast<unsigned char>(c)) != 0; });
			if (digits) {
				f.function =
				        std::string(rest.substr(0, at)) + " [torch.compile:" + std::string(line) + "]";
			}
		}
	}

	auto basename_of = [](std::string_view p) -> std::string_view {
		auto slash = p.rfind('/');
		return (slash == std::string_view::npos || slash + 1 >= p.size()) ? p : p.substr(slash + 1);
	};

	if (f.filename.starts_with("<eval_with_key>") ||
	    f.filename.find("/fx_graph_runnable.py") != std::string::npos) {
		f.filename = "[torch.fx]";
	} else if (f.filename.find("torchinductor") != std::string::npos) {
		auto base = basename_of(f.filename);
		f.filename = base.empty() ? "[torchinductor]" : ("[torchinductor]/" + std::string(base));
		if (f.function == "call") {
			f.function = "inductor_compiled_graph [torch.compile]";
		}
	} else if (f.filename.find("/.triton/cache/") != std::string::npos ||
	           f.filename.find("/triton/cache/") != std::string::npos) {
		auto base = basename_of(f.filename);
		f.filename = base.empty() ? "[triton]" : ("[triton]/" + std::string(base));
	}
	return f;
}

bool is_eval_frame(std::string_view function) {
	return function.find("_PyEval_EvalFrameDefault") != std::string_view::npos ||
	       function.find("PyEval_EvalFrameEx") != std::string_view::npos ||
	       function.find("_PyEval_Vector") != std::string_view::npos;
}

bool is_cpython_entry_frame(std::string_view function, std::string_view module) {
	if (is_eval_frame(function)) {
		return true;
	}
	if (function.find("_PyFunction_Vectorcall") != std::string_view::npos ||
	    function.find("_PyObject_Vectorcall") != std::string_view::npos ||
	    function.find("PyObject_Vectorcall") != std::string_view::npos ||
	    function.find("_PyObject_FastCall") != std::string_view::npos ||
	    function.find("PyEval_EvalCode") != std::string_view::npos ||
	    function.find("cfunction_call") != std::string_view::npos ||
	    function.find("method_vectorcall") != std::string_view::npos) {
		return true;
	}
	return module.find("libpython3") != std::string_view::npos ||
	       module.find("/python3.") != std::string_view::npos || module == "python3" || module == "python";
}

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
		if (read_tstate_tid(mem, tstate, layout) == tid) {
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
		if (layout.frame_owner != 0) {
			uint8_t owner = 0;
			if (mem.read(frame + layout.frame_owner, &owner, sizeof(owner)) &&
			    owner == kFrameOwnedByCStack) {
				frame = prev;
				continue;
			}
		}
		code &= ~layout.frame_code_tag_mask;
		if (code != 0) {
			uint64_t name_obj = 0;
			uint64_t file_obj = 0;
			read_u64(mem, code + layout.code_name, name_obj);
			read_u64(mem, code + layout.code_filename, file_obj);
			std::string fn = read_py_string(mem, name_obj, layout);
			std::string file = read_py_string(mem, file_obj, layout);
			if (!fn.empty()) {
				out.push_back(Frame{std::move(fn), std::move(file)});
			}
		}
		frame = prev;
	}
	return out;
}

}  // namespace etrace::unwind::cpython
