#include "agent/source/offcpu/bpf_object.h"

#include <bpf/btf.h>
#include <sys/resource.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstdarg>
#include <cstdio>
#include <format>
#include <mutex>
#include <vector>

namespace etrace::agent::offcpu {

namespace {

thread_local std::string* g_capture = nullptr;

int print_libbpf(enum libbpf_print_level level, const char* fmt, va_list args) {
	if (!g_capture || level == LIBBPF_DEBUG) {
		return 0;
	}
	char buf[1024];
	int n = std::vsnprintf(buf, sizeof buf, fmt, args);
	if (n > 0) {
		g_capture->append(buf, std::min<size_t>(static_cast<size_t>(n), sizeof buf - 1));
		constexpr size_t kKeep = 16 << 10;
		if (g_capture->size() > 2 * kKeep) {
			g_capture->erase(0, g_capture->size() - kKeep);
		}
	}
	return n;
}

void install_printer() {
	static std::once_flag once;
	std::call_once(once, [] { libbpf_set_print(print_libbpf); });
}

std::string errstr(int err) {
	return std::strerror(err < 0 ? -err : err);
}

std::string tail(const std::string& s, size_t n) {
	return s.size() <= n ? s : s.substr(s.size() - n);
}

}  // namespace

void raise_memlock() {
	rlimit rl{RLIM_INFINITY, RLIM_INFINITY};
	if (setrlimit(RLIMIT_MEMLOCK, &rl) != 0) {
		throw Error(std::format("remove memlock: {}", std::strerror(errno)));
	}
}

BpfObject::BpfObject(std::string_view elf, const std::string& name) {
	install_printer();
	std::string log;
	g_capture = &log;
	bpf_object_open_opts opts{};
	opts.sz = sizeof(opts);
	opts.object_name = name.c_str();
	obj_ = bpf_object__open_mem(elf.data(), elf.size(), &opts);
	g_capture = nullptr;
	if (!obj_) {
		throw Error(std::format("load spec {}: {}: {}", name, errstr(errno), tail(log, 2048)));
	}
}

BpfObject::~BpfObject() {
	if (obj_) {
		bpf_object__close(obj_);
	}
}

BpfObject::RuntimeStats BpfObject::runtime_stats() const {
	RuntimeStats stats;
	bpf_program* program;
	bpf_object__for_each_program(program, obj_) {
		int fd = bpf_program__fd(program);
		if (fd < 0) {
			continue;
		}
		bpf_prog_info info{};
		__u32 len = sizeof(info);
		if (bpf_obj_get_info_by_fd(fd, &info, &len) == 0) {
			stats.run_time_ns += info.run_time_ns;
			stats.run_cnt += info.run_cnt;
		}
	}
	return stats;
}

bpf_map* BpfObject::map(const std::string& name) const {
	auto* m = bpf_object__find_map_by_name(obj_, name.c_str());
	if (!m) {
		throw Error(std::format("bpf map \"{}\" not found", name));
	}
	return m;
}

bpf_program* BpfObject::program(const std::string& name) const {
	auto* p = bpf_object__find_program_by_name(obj_, name.c_str());
	if (!p) {
		throw Error(std::format("bpf program \"{}\" not found", name));
	}
	return p;
}

bool BpfObject::has_program(const std::string& name) const {
	return bpf_object__find_program_by_name(obj_, name.c_str()) != nullptr;
}

std::string BpfObject::read_iter(const std::string& prog) const {
	std::unique_ptr<bpf_link, decltype(&bpf_link__destroy)> link(bpf_program__attach_iter(program(prog), nullptr),
	                                                             bpf_link__destroy);
	if (!link) {
		throw Error(std::format("attach iterator {}: {}", prog, errstr(errno)));
	}
	int fd = bpf_iter_create(bpf_link__fd(link.get()));
	if (fd < 0) {
		throw Error(std::format("create iterator {}: {}", prog, errstr(errno)));
	}
	std::string out;
	char buf[16 << 10];
	for (;;) {
		ssize_t n = ::read(fd, buf, sizeof buf);
		if (n < 0 && errno == EINTR) {
			continue;
		}
		if (n <= 0) {
			int err = n < 0 ? errno : 0;
			::close(fd);
			if (err != 0) {
				throw Error(std::format("read iterator {}: {}", prog, errstr(err)));
			}
			return out;
		}
		out.append(buf, static_cast<size_t>(n));
	}
}

void BpfObject::set_max_entries(const std::string& name, uint32_t n) {
	if (int err = bpf_map__set_max_entries(map(name), n); err != 0) {
		throw Error(std::format("size map {}: {}", name, errstr(err)));
	}
}

uint64_t fit_map_budget(bpf_object* object, uint64_t limit) {
	const int cpus = libbpf_num_possible_cpus();
	if (cpus <= 0)
		throw Error("cannot account per-CPU BPF maps");
	struct HashCapacity {
		bpf_map* map;
		uint32_t minimum;
		uint64_t quantum;
		uint64_t extra_units;
		__uint128_t unit_bytes;
	};
	std::vector<HashCapacity> hashes;
	__uint128_t fixed = 0, reserved = 0, elastic = 0;
	bpf_map* map;
	bpf_object__for_each_map(map, object) {
		const auto type = bpf_map__type(map);
		if (type == BPF_MAP_TYPE_TASK_STORAGE)
			throw Error("task storage lacks fixed map accounting");
		const auto count = bpf_map__max_entries(map);
		if (type == BPF_MAP_TYPE_RINGBUF) {
			fixed += uint64_t{count} + 8192;
			continue;
		}
		fixed += 4096;
		const bool per_cpu = type == BPF_MAP_TYPE_PERCPU_ARRAY || type == BPF_MAP_TYPE_PERCPU_HASH ||
		                     type == BPF_MAP_TYPE_LRU_PERCPU_HASH;
		const uint64_t value = (uint64_t{bpf_map__value_size(map)} + 7) & ~uint64_t{7};
		const __uint128_t entry = bpf_map__key_size(map) + value * (per_cpu ? cpus : 1);
		const bool lru = type == BPF_MAP_TYPE_LRU_HASH || type == BPF_MAP_TYPE_LRU_PERCPU_HASH;
		if (!lru && type != BPF_MAP_TYPE_HASH && type != BPF_MAP_TYPE_PERCPU_HASH) {
			fixed += count * entry;
			continue;
		}
		// The kernel rounds per-CPU LRU freelists to equal lengths, independently of value replication.
		const uint64_t quantum = lru && (bpf_map__map_flags(map) & BPF_F_NO_COMMON_LRU) ? cpus : 1;
		const auto minimum = std::min(count, 64u);
		const auto floor_units = (minimum + quantum - 1) / quantum;
		const auto extra_units = (count + quantum - 1) / quantum - floor_units;
		const auto unit_bytes = (entry + 64) * quantum;  // Includes hash buckets and allocator metadata.
		reserved += floor_units * unit_bytes;
		elastic += extra_units * unit_bytes;
		hashes.push_back({map, minimum, quantum, extra_units, unit_bytes});
	}
	if (fixed > limit)
		throw Error("fixed BPF maps exceed local budget");
	const auto required = fixed + reserved;
	if (required > limit)
		throw Error("BPF map budget cannot fit minimum capacity");
	if (elastic <= limit - required)
		return static_cast<uint64_t>(required + elastic);

	// Keep the existing 10% sizing margin only on discretionary entries, never on a map's minimum.
	const auto available = (limit - required) * 9 / 10;
	auto result = required;
	for (const auto& hash : hashes) {
		const auto units = hash.extra_units * available / elastic;
		const auto count = hash.minimum + units * hash.quantum;
		if (count < bpf_map__max_entries(hash.map)) {
			if (int err = bpf_map__set_max_entries(hash.map, static_cast<uint32_t>(count)); err != 0)
				throw Error(std::format("size map {}: {}", bpf_map__name(hash.map), errstr(err)));
		}
		result += units * hash.unit_bytes;
	}
	if (result > limit)
		throw Error("BPF map reservation exceeded");
	return static_cast<uint64_t>(result);
}

void BpfObject::load() {
	std::string log;
	g_capture = &log;
	int err = bpf_object__load(obj_);
	g_capture = nullptr;
	if (err != 0) {
		throw Error(std::format("load collection {}: {}\n{}", bpf_object__name(obj_), errstr(err),
		                        tail(log, 4096)));
	}
}

void* BpfObject::var_ptr(const std::string& section, const std::string& var, size_t size) {
	const btf* b = bpf_object__btf(obj_);
	if (!b) {
		throw Error("bpf object has no BTF");
	}
	int id = btf__find_by_name_kind(b, section.c_str(), BTF_KIND_DATASEC);
	if (id < 0) {
		throw Error(std::format("bpf section {} not found", section));
	}
	const btf_type* sec = btf__type_by_id(b, static_cast<__u32>(id));
	const btf_var_secinfo* vs = btf_var_secinfos(sec);
	for (int i = 0; i < btf_vlen(sec); i++) {
		const btf_type* v = btf__type_by_id(b, vs[i].type);
		if (var != btf__name_by_offset(b, v->name_off)) {
			continue;
		}
		if (vs[i].size != size) {
			throw Error(std::format("bpf variable {} has size {}, want {}", var, vs[i].size, size));
		}
		size_t sz = 0;
		auto* data = static_cast<char*>(bpf_map__initial_value(map(section), &sz));
		if (!data || vs[i].offset + size > sz) {
			throw Error(std::format("bpf variable {} is not addressable", var));
		}
		return data + vs[i].offset;
	}
	throw Error(std::format("bpf variable \"{}\" not found", var));
}

std::unique_ptr<Link> BpfObject::attach(const std::string& prog) {
	auto* l = bpf_program__attach(program(prog));
	if (!l) {
		throw Error(std::format("attach {}: {}", prog, errstr(errno)));
	}
	return std::make_unique<Link>(l);
}

std::unique_ptr<Link> BpfObject::attach_uprobe(const std::string& prog, const std::string& path,
                                               const std::string& symbol, bool retprobe, uint64_t cookie) {
	bpf_uprobe_opts opts{};
	opts.sz = sizeof(opts);
	opts.func_name = symbol.c_str();
	opts.retprobe = retprobe;
	opts.bpf_cookie = cookie;
	auto* l = bpf_program__attach_uprobe_opts(program(prog), -1, path.c_str(), 0, &opts);
	if (!l) {
		throw Error(std::format("uprobe {}:{}: {}", path, symbol, errstr(errno)));
	}
	return std::make_unique<Link>(l);
}

void BpfObject::set_autoload(const std::string& prog, bool on) {
	if (int err = bpf_program__set_autoload(program(prog), on); err != 0) {
		throw Error(std::format("set autoload {}: {}", prog, errstr(-err)));
	}
}

bool attach_cookies_supported() {
	return libbpf_probe_bpf_helper(BPF_PROG_TYPE_KPROBE, BPF_FUNC_get_attach_cookie, nullptr) == 1;
}

bool task_storage_supported() {
	if (libbpf_probe_bpf_map_type(BPF_MAP_TYPE_TASK_STORAGE, nullptr) != 1) {
		return false;
	}
	std::unique_ptr<btf, decltype(&btf__free)> types(btf__load_vmlinux_btf(), btf__free);
	if (!types) {
		return false;
	}
	int id = btf__find_by_name_kind(types.get(), "bpf_local_storage_map", BTF_KIND_STRUCT);
	if (id < 0) {
		return false;
	}
	const btf_type* t = btf__type_by_id(types.get(), static_cast<__u32>(id));
	const btf_member* m = btf_members(t);
	for (int i = 0; i < btf_vlen(t); ++i) {
		std::string_view name = btf__name_by_offset(types.get(), m[i].name_off);
		if (name == "bpf_ma" || name == "use_kmalloc_nolock") {
			return true;
		}
	}
	return false;
}

}  // namespace etrace::agent::offcpu
