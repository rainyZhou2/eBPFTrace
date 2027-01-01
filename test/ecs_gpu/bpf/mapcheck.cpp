// SPDX-License-Identifier: Apache-2.0
#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <map>
#include <memory>
#include <string_view>

#include "agent/source/offcpu/bpf_object.h"

namespace {
using Object = std::unique_ptr<bpf_object, decltype(&bpf_object__close)>;
using etrace::agent::offcpu::fit_map_budget;

struct Spec {
	Object object;
	std::map<bpf_map*, uint32_t> initial;
	uint64_t bytes = 0;
	explicit Spec(const char* path) : object(bpf_object__open_file(path, nullptr), bpf_object__close) {
		if (!object)
			throw etrace::Error("open BPF object");
		bpf_program* program;
		bpf_object__for_each_program(program, object.get()) {
			if (bpf_program__set_autoload(program, false))
				throw etrace::Error("disable autoload");
		}
		bpf_map* map;
		bpf_object__for_each_map(map, object.get()) {
			initial.emplace(map, bpf_map__max_entries(map));
		}
	}

	void fit(uint64_t limit) {
		bytes = fit_map_budget(object.get(), limit);
		if (bytes > limit || fit_map_budget(object.get(), UINT64_MAX) != bytes)
			throw etrace::Error("invalid budget");
	}

	void load(const char* scenario, const char* spec) const {
		if (bpf_object__load(object.get()))
			throw etrace::Error("map creation failed");
		bpf_program* program;
		bpf_object__for_each_program(program, object.get()) {
			if (bpf_program__fd(program) >= 0)
				throw etrace::Error("unexpected program load");
		}
		bpf_map* map;
		bpf_object__for_each_map(map, object.get()) {
			bpf_map_info info{};
			uint32_t len = sizeof(info);
			if (bpf_obj_get_info_by_fd(bpf_map__fd(map), &info, &len))
				throw etrace::Error("map info unavailable");
			const auto n = bpf_map__max_entries(map);
			const auto original = initial.at(map);
			const auto cpus = static_cast<uint64_t>(libbpf_num_possible_cpus());
			const bool lru =
			        info.type == BPF_MAP_TYPE_LRU_HASH || info.type == BPF_MAP_TYPE_LRU_PERCPU_HASH;
			const bool hash =
			        lru || info.type == BPF_MAP_TYPE_HASH || info.type == BPF_MAP_TYPE_PERCPU_HASH;
			const auto quantum = (lru && (info.map_flags & BPF_F_NO_COMMON_LRU)) ? cpus : 1;
			if (n > original || (hash ? n < std::min(original, 64u) : n != original) ||
			    info.max_entries != ((n + quantum - 1) / quantum) * quantum)
				throw etrace::Error("kernel map capacity mismatch");
			std::printf("map,%s,%s,%s,%u,%u,%u,%u,%u,%u,%u\n", scenario, spec, bpf_map__name(map),
			            info.type, info.map_flags, original, n, info.max_entries, info.key_size,
			            info.value_size);
		}
	}
};

bool verify(const char* scenario, uint64_t limit, bool linux_events, bool expect_ok, bool plan) {
	try {
		Spec profile("offcpu.bpf.o");
		const auto portion = linux_events ? limit / 2 : limit;
		profile.fit(portion);
		if (!plan)
			profile.load(scenario, "offcpu");
		uint64_t linux_bytes = 0;
		if (linux_events) {
			Spec facts("linux.bpf.o");
			facts.fit(portion);
			if (!plan)
				facts.load(scenario, "linux");
			linux_bytes = facts.bytes;
		}
		std::printf("result,%s,%lu,%lu,%lu,%s\n", scenario, limit, profile.bytes, linux_bytes,
		            plan ? "estimate" : "ok");
		return expect_ok && profile.bytes + linux_bytes <= limit;
	} catch (const etrace::Error& error) {
		std::printf("result,%s,%lu,0,0,%s\n", scenario, limit, error.what());
		return !expect_ok && (std::string_view(error.what()) == "BPF map budget cannot fit minimum capacity" ||
		                      std::string_view(error.what()) == "fixed BPF maps exceed local budget");
	}
}
}  // namespace

int main(int argc, char** argv) {
	const std::string_view mode = argc == 2 ? argv[1] : "";
	const bool plan = mode == "--plan";
	const bool fixed = mode == "fixed" || plan;
	if (!fixed && mode != "baseline") {
		std::fputs("usage: mapcheck baseline|fixed|--plan\n", stderr);
		return 2;
	}
	if (!plan && libbpf_num_possible_cpus() != 128) {
		std::fputs("kernel reproduction requires 128 possible CPUs\n", stderr);
		return 2;
	}
	bool pass = verify("standard64", 64ull << 20, false, fixed, plan);
	pass &= verify("standard96", 96ull << 20, false, true, plan);
	pass &= verify("linux64", 64ull << 20, true, fixed, plan);
	pass &= verify("linux96", 96ull << 20, true, fixed, plan);
	pass &= verify("linux128", 128ull << 20, true, fixed, plan);
	pass &= verify("linux192", 192ull << 20, true, true, plan);
	pass &= verify("too_small", 1ull << 20, false, false, plan);
	return pass && std::fflush(stdout) == 0 && !std::ferror(stdout) ? 0 : 1;
}
