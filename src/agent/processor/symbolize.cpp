#include "agent/processor/symbolize.h"

#include <array>
#include <string_view>

#include "unwind/cpython.h"

namespace etrace::agent::symbolize {

void decode_fields(config::Fields& f, Options& o) {
	f("process_cache", o.process_cache)("process_ttl", o.process_ttl)("elf_cache", o.elf_cache)(
	        "symbol_cache", o.symbol_cache)("debuginfod", o.debuginfod);
}

Processor::Processor(std::unique_ptr<symbol::Resolver> r, std::unique_ptr<symbol::DebugFinder> d,
                     int symbol_cache_capacity)
    : debuginfod_(std::move(d)),
      r_(std::move(r)),
      cache_(symbol_cache_capacity > 0
                     ? std::make_unique<BoundedSymbolCache>(static_cast<size_t>(symbol_cache_capacity))
                     : nullptr) {}

std::unique_ptr<Processor> Processor::from_options(const Options& o, const Deps& deps) {
	symbol::Config rc;
	rc.proc_root = deps.proc_root;
	rc.process_cache = o.process_cache;
	rc.process_ttl = o.process_ttl;
	rc.elf_cache = o.elf_cache;
	std::unique_ptr<symbol::DebugFinder> d;
	if (!o.debuginfod.urls.empty()) {
#ifdef ETRACE_LOCAL_ONLY
		throw Error("debuginfod is unavailable in the local tool");
#else
		d = std::make_unique<symbol::Debuginfod>(o.debuginfod, deps.log, deps.registry);
		rc.debug = d.get();
#endif
	}
	auto r = std::make_unique<symbol::ProcResolver>(rc);
	return std::make_unique<Processor>(std::move(r), std::move(d), o.symbol_cache);
}

void Processor::process(model::Batch& b) {
	auto chain = [this](std::vector<model::Hop>& c) {
		for (auto& h : c) {
			resolve(h.task.pid, h.wake_stack);
			resolve(h.task.pid, h.wait_stack);
			label_gpu_interrupt(h);
		}
	};
	for (auto& s : b.offcpu) {
		resolve(s.task.pid, s.stack);
		chain(s.chain);
	}
	for (auto& e : b.events) {
		resolve(e.task.pid, e.stack);
		chain(e.chain);
	}
}

namespace {

constexpr std::array<std::string_view, 6> kTracingPrefixes = {"bpf_prog_",    "bpf_trace_run",  "__bpf_trace_",
                                                              "__traceiter_", "trace_call_bpf", "perf_trace_"};

bool tracing_frame(const model::Frame& f) {
	if (f.kind != model::FrameKind::kernel) {
		return false;
	}
	for (auto p : kTracingPrefixes) {
		if (f.function.starts_with(p)) {
			return true;
		}
	}
	return false;
}

bool is_python_frame(const model::Frame& f) {
	return f.kind == model::FrameKind::user && f.address == 0 && !f.function.empty() &&
	       (f.module.ends_with(".py") || f.module == "[python]" || f.module == "[torch.fx]" ||
	        f.module.starts_with("[torchinductor]") || f.module.starts_with("[triton]") ||
	        (f.module.size() >= 2 && f.module.front() == '<' && f.module.find('>') != std::string::npos));
}

void normalize_ai_runtime_frame(model::Frame& f) {
	if (f.kind == model::FrameKind::user) {
		if (f.module.find("/.triton/cache/") != std::string::npos ||
		    f.module.find("/triton/cache/") != std::string::npos) {
			f.module = "[triton]";
		} else if (f.module.find("torchinductor") != std::string::npos && !f.module.starts_with("[")) {
			f.module = "[torchinductor]";
		}
	} else if (f.kind == model::FrameKind::gpu_kernel) {
		if (f.function.starts_with("triton_") && f.function.find("[triton]") == std::string::npos) {
			f.function += " [triton]";
		}
	}
}

// Splices trailing pre-resolved Python frames into the native stack at the
// innermost CPython eval frame so flame graphs show Python -> C++ -> CUDA -> Kernel.
void splice_python_frames(model::Stack& st) {
	size_t py_start = st.size();
	while (py_start > 0 && is_python_frame(st[py_start - 1])) {
		--py_start;
	}
	if (py_start == st.size() || py_start == 0) {
		return;
	}
	size_t eval_pos = py_start;
	for (size_t i = 0; i < py_start; ++i) {
		if (st[i].kind == model::FrameKind::user && unwind::cpython::is_eval_frame(st[i].function)) {
			eval_pos = i;
			break;
		}
	}
	if (eval_pos == py_start) {
		for (size_t i = 0; i < py_start; ++i) {
			if (st[i].kind == model::FrameKind::user &&
			    unwind::cpython::is_cpython_entry_frame(st[i].function, st[i].module)) {
				eval_pos = i;
				break;
			}
		}
	}
	if (eval_pos == py_start) {
		return;
	}
	model::Stack py(std::make_move_iterator(st.begin() + static_cast<std::ptrdiff_t>(py_start)),
	                std::make_move_iterator(st.end()));
	st.erase(st.begin() + static_cast<std::ptrdiff_t>(py_start), st.end());
	st.insert(st.begin() + static_cast<std::ptrdiff_t>(eval_pos), std::make_move_iterator(py.begin()),
	          std::make_move_iterator(py.end()));
}

}  // namespace

// label_gpu_interrupt names a hard IRQ wakeup raised by the NVIDIA driver
// "[gpu]": the GPU signalled that the work the thread waited for is done.
void Processor::label_gpu_interrupt(model::Hop& h) {
	if (h.task.comm != "[hardirq]") {
		return;
	}
	for (const auto& f : h.wake_stack) {
		if (f.kind == model::FrameKind::kernel &&
		    (f.function.starts_with("nvidia_isr") || f.function.starts_with("nv_post_event") ||
		     f.function.ends_with(" [nvidia]"))) {
			h.task.comm = "[gpu]";
			return;
		}
	}
}

void Processor::invalidate_pid(uint32_t pid) {
	if (cache_) {
		cache_->invalidate_pid(pid);
	}
	if (r_) {
		r_->invalidate_pid(pid);
	}
}

void Processor::set_redact_epoch(uint64_t epoch) noexcept {
	redact_epoch_.store(epoch, std::memory_order_release);
}

size_t Processor::cached_symbols() const {
	return cache_ ? cache_->size() : 0;
}

symbol::Resolved Processor::resolve_user(uint32_t pid, uint64_t addr) {
	if (!cache_) {
		return r_->user(pid, addr);
	}
	const auto scope = r_->user_scope(pid, addr);
	if (!scope) {
		return r_->user(pid, addr);
	}
	const ProcessSymbolScope proc_scope{
	        .pid = pid,
	        .exec_generation = scope->exec_generation,
	        .mapping_generation = scope->mapping_generation,
	        .redact_epoch = redact_epoch_.load(std::memory_order_acquire),
	};
	const SymbolCacheKey key{
	        .build_id = scope->build_id,
	        .mapping_generation = scope->mapping_generation,
	        .module_offset = scope->module_offset,
	        .options_flags = 0,
	};
	if (auto hit = cache_->lookup(proc_scope, key)) {
		return std::move(*hit);
	}
	auto resolved = r_->user(pid, addr);
	if (!resolved.function.empty()) {
		cache_->put(proc_scope, key, resolved);
	}
	return resolved;
}

void Processor::resolve(uint32_t pid, model::Stack& st) {
	for (auto& f : st) {
		if (!f.function.empty()) {
			normalize_ai_runtime_frame(f);
			continue;
		}
		symbol::Resolved r;
		if (f.kind == model::FrameKind::kernel) {
			r = r_->kernel(f.address);
		} else if (f.kind == model::FrameKind::user) {
			r = resolve_user(pid, f.address);
		} else if (f.kind == model::FrameKind::gpu_kernel && f.address != 0) {
			// The host stub of a CUDA kernel carries the kernel's name.
			r = resolve_user(pid, f.address);
			r.module = model::kGpuKernelModule;
		} else {
			continue;
		}
		f.function = std::move(r.function);
		f.module = std::move(r.module);
		normalize_ai_runtime_frame(f);
	}
	// Drop the innermost kernel frames that belong to the tracing machinery
	// that captured the stack rather than to the traced code.
	size_t i = 0;
	while (i < st.size() && tracing_frame(st[i])) {
		i++;
	}
	st.erase(st.begin(), st.begin() + static_cast<std::ptrdiff_t>(i));
	splice_python_frames(st);
}

}  // namespace etrace::agent::symbolize
