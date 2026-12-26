#include "agent/source/offcpu/python_unwinder.h"

#include <bpf/bpf.h>

#include <algorithm>
#include <filesystem>
#include <fstream>
#include <string_view>

#include "agent/source/offcpu/decode.h"

namespace etrace::agent::offcpu {

namespace {

constexpr size_t kMaxPythonProcs = 256;
constexpr size_t kCodeCacheCapacity = 16384;

bool is_python_comm(const std::string& proc_root, uint32_t pid) {
	std::ifstream in(std::filesystem::path(proc_root) / std::to_string(pid) / "comm");
	std::string comm;
	if (!std::getline(in, comm)) {
		return false;
	}
	return comm.starts_with("python") || comm.starts_with("pt_") || comm.starts_with("vllm") ||
	       comm.starts_with("ray::");
}

std::string short_filename(std::string_view path) {
	auto slash = path.rfind('/');
	if (slash == std::string_view::npos || slash + 1 >= path.size()) {
		return std::string(path);
	}
	// Keep parent/file.py when available for disambiguation (e.g. nn/linear.py).
	auto prev = path.rfind('/', slash > 0 ? slash - 1 : 0);
	if (prev != std::string_view::npos && prev < slash) {
		return std::string(path.substr(prev + 1));
	}
	return std::string(path.substr(slash + 1));
}

}  // namespace

PythonUnwinder::PythonUnwinder(std::string proc_root, uint32_t target_pid, int py_tstates_fd, int py_stacks_fd,
                               int py_procs_fd, log::Logger log)
    : proc_root_(std::move(proc_root)),
      target_pid_(target_pid),
      py_tstates_fd_(py_tstates_fd),
      py_stacks_fd_(py_stacks_fd),
      py_procs_fd_(py_procs_fd),
      log_(std::move(log)),
      code_cache_(kCodeCacheCapacity, Duration(0)) {}

model::Frame PythonUnwinder::to_model_frame(const unwind::cpython::Frame& raw) {
	auto f = unwind::cpython::normalize_frame(raw);
	std::string mod;
	if (f.filename.empty()) {
		mod = "[python]";
	} else if (f.filename.front() == '[') {
		mod = std::move(f.filename);
	} else {
		mod = short_filename(f.filename);
	}
	return model::Frame{0, std::move(f.function), std::move(mod), model::FrameKind::user};
}

void PythonUnwinder::refresh_process(uint32_t pid) {
	unwind::cpython::RuntimeInfo info;
	{
		std::lock_guard lock(mu_);
		auto it = runtimes_.find(pid);
		if (it != runtimes_.end()) {
			info = it->second;
		}
	}
	bool newly_attached = false;
	if (info.runtime_addr == 0) {
		auto located = unwind::cpython::locate_runtime(proc_root_, pid);
		if (!located) {
			return;
		}
		info = *located;
		newly_attached = true;
		std::lock_guard lock(mu_);
		if (runtimes_.size() >= kMaxPythonProcs) {
			return;
		}
		runtimes_.emplace(pid, info);
	}

	if (py_procs_fd_ >= 0 && info.layout.runtime_interpreters_head <= UINT16_MAX &&
	    info.layout.interp_tstate_head <= UINT16_MAX) {
		RawPyProcCfg proc_cfg{};
		proc_cfg.runtime_addr = info.runtime_addr;
		proc_cfg.code_tag_mask = info.layout.frame_code_tag_mask;
		proc_cfg.interp_head_off = static_cast<uint16_t>(info.layout.runtime_interpreters_head);
		proc_cfg.tstate_head_off = static_cast<uint16_t>(info.layout.interp_tstate_head);
		proc_cfg.tstate_next_off = static_cast<uint16_t>(info.layout.tstate_next);
		proc_cfg.tstate_tid_off = static_cast<uint16_t>(info.layout.tstate_native_tid);
		proc_cfg.pthread_tid_off =
		        info.layout.version.minor == 10 ? unwind::cpython::kGlibcPthreadTidOffset : 0;
		proc_cfg.tstate_frame_off = static_cast<uint16_t>(info.layout.tstate_frame_or_cframe);
		proc_cfg.cframe_frame_off = static_cast<uint16_t>(info.layout.cframe_current_frame);
		proc_cfg.frame_prev_off = static_cast<uint16_t>(info.layout.frame_previous);
		proc_cfg.frame_code_off = static_cast<uint16_t>(info.layout.frame_code);
		proc_cfg.frame_owner_off = static_cast<uint16_t>(info.layout.frame_owner);
		proc_cfg.frame_via_cframe = info.layout.frame_via_cframe ? 1 : 0;
		bpf_map_update_elem(py_procs_fd_, &pid, &proc_cfg, BPF_ANY);
	}

	unwind::cpython::ProcessMemoryReader mem(pid);
	auto tstates = unwind::cpython::enumerate_thread_states(mem, info.runtime_addr, info.layout);
	for (auto [tid, addr] : tstates) {
		RawPyTStateCfg cfg{};
		cfg.tstate_addr = addr;
		cfg.code_tag_mask = info.layout.frame_code_tag_mask;
		cfg.tstate_frame_off = static_cast<uint16_t>(info.layout.tstate_frame_or_cframe);
		cfg.cframe_frame_off = static_cast<uint16_t>(info.layout.cframe_current_frame);
		cfg.frame_prev_off = static_cast<uint16_t>(info.layout.frame_previous);
		cfg.frame_code_off = static_cast<uint16_t>(info.layout.frame_code);
		cfg.frame_owner_off = static_cast<uint16_t>(info.layout.frame_owner);
		cfg.frame_via_cframe = info.layout.frame_via_cframe ? 1 : 0;
		bpf_map_update_elem(py_tstates_fd_, &tid, &cfg, BPF_ANY);
	}
	if (newly_attached) {
		log_.info("python runtime attached",
		          {{"pid", std::to_string(pid)},
		           {"version", std::to_string(info.layout.version.major) + "." +
		                               std::to_string(info.layout.version.minor) +
		                               (info.layout.free_threaded ? "t" : "")},
		           {"debug_offsets", info.layout.from_debug_offsets ? "true" : "false"},
		           {"threads", std::to_string(tstates.size())}});
	}
}

void PythonUnwinder::sync() {
	if (py_tstates_fd_ < 0) {
		return;
	}
	// Evict exited processes from runtime cache.
	{
		std::lock_guard lock(mu_);
		std::error_code ec;
		for (auto it = runtimes_.begin(); it != runtimes_.end();) {
			auto p = std::filesystem::path(proc_root_) / std::to_string(it->first);
			if (!std::filesystem::exists(p, ec)) {
				it = runtimes_.erase(it);
			} else {
				++it;
			}
		}
	}

	if (target_pid_ != 0) {
		refresh_process(target_pid_);
		return;
	}

	std::error_code ec;
	for (const auto& entry : std::filesystem::directory_iterator(proc_root_, ec)) {
		auto name = entry.path().filename().string();
		if (name.empty() || name.find_first_not_of("0123456789") != std::string::npos) {
			continue;
		}
		uint32_t pid = static_cast<uint32_t>(std::stoul(name));
		if (pid == 0) {
			continue;
		}
		bool known = false;
		{
			std::lock_guard lock(mu_);
			known = runtimes_.contains(pid);
		}
		if (known || is_python_comm(proc_root_, pid)) {
			refresh_process(pid);
		}
	}
}

std::vector<model::Frame> PythonUnwinder::resolve_stack(uint32_t tgid, uint64_t py_stack_id) {
	if (py_stacks_fd_ < 0 || py_stack_id == 0) {
		return {};
	}
	RawPyStack raw{};
	if (bpf_map_lookup_elem(py_stacks_fd_, &py_stack_id, &raw) != 0 || raw.len == 0) {
		return {};
	}
	unwind::cpython::RuntimeInfo info;
	{
		std::lock_guard lock(mu_);
		auto it = runtimes_.find(tgid);
		if (it == runtimes_.end()) {
			return {};
		}
		info = it->second;
	}

	const uint32_t n = std::min<uint32_t>(raw.len, kMaxPyStackDepth);
	unwind::cpython::ProcessMemoryReader mem(tgid);
	std::vector<model::Frame> out;
	out.reserve(n);
	for (uint32_t i = 0; i < n; ++i) {
		uint64_t code = raw.codes[i];
		if (code == 0) {
			continue;
		}
		CodeKey ck{tgid, code};
		if (auto cached = code_cache_.get(ck)) {
			out.push_back(std::move(*cached));
			continue;
		}
		if (auto resolved = unwind::cpython::resolve_code_object(mem, code, info.layout)) {
			auto frame = to_model_frame(*resolved);
			code_cache_.add(ck, frame);
			out.push_back(std::move(frame));
		}
	}
	return out;
}

std::vector<model::Frame> PythonUnwinder::unwind_live(uint32_t tgid, uint32_t tid) {
	unwind::cpython::RuntimeInfo info;
	{
		std::lock_guard lock(mu_);
		auto it = runtimes_.find(tgid);
		if (it != runtimes_.end()) {
			info = it->second;
		}
	}
	if (info.runtime_addr == 0) {
		auto located = unwind::cpython::locate_runtime(proc_root_, tgid);
		if (!located) {
			return {};
		}
		info = *located;
		std::lock_guard lock(mu_);
		if (runtimes_.size() < kMaxPythonProcs) {
			runtimes_.emplace(tgid, info);
		}
	}
	unwind::cpython::ProcessMemoryReader mem(tgid);
	auto frames = unwind::cpython::unwind_thread(mem, info.runtime_addr, info.layout, tid);
	std::vector<model::Frame> out;
	out.reserve(frames.size());
	for (const auto& f : frames) {
		out.push_back(to_model_frame(f));
	}
	return out;
}

}  // namespace etrace::agent::offcpu
