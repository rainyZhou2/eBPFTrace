#include <gtest/gtest.h>

#include <algorithm>
#include <memory>
#include <string_view>

#include "agent/source/offcpu/bpf_object.h"

namespace etrace::agent::linux_source::objects {
extern const std::string_view linux_core;
}

namespace etrace::agent::offcpu::objects {
extern const std::string_view offcpu_fp;
extern const std::string_view offcpu_fp_ts;
}  // namespace etrace::agent::offcpu::objects

namespace etrace::agent::offcpu {
namespace {
using Object = std::unique_ptr<bpf_object, decltype(&bpf_object__close)>;

Object open_spec(std::string_view elf) {
	return Object(bpf_object__open_mem(elf.data(), elf.size(), nullptr), bpf_object__close);
}

TEST(BpfMapBudgetTest, ReservesAllHashFloorsBeforeScalingLargeTables) {
	for (auto elf : {objects::offcpu_fp, linux_source::objects::linux_core}) {
		auto floor = open_spec(elf);
		auto object = open_spec(elf);
		ASSERT_TRUE(floor);
		ASSERT_TRUE(object);
		bpf_map* map;
		bpf_object__for_each_map(map, floor.get()) {
			const auto type = bpf_map__type(map);
			if (type == BPF_MAP_TYPE_HASH || type == BPF_MAP_TYPE_PERCPU_HASH ||
			    type == BPF_MAP_TYPE_LRU_HASH || type == BPF_MAP_TYPE_LRU_PERCPU_HASH) {
				ASSERT_EQ(bpf_map__set_max_entries(map, 64), 0);
			}
		}
		const auto minimum = fit_map_budget(floor.get(), UINT64_MAX);
		const auto full = fit_map_budget(object.get(), UINT64_MAX);
		ASSERT_LT(minimum, full);
		EXPECT_EQ(fit_map_budget(object.get(), full), full);
		EXPECT_THROW(fit_map_budget(object.get(), minimum - 1), Error);
		EXPECT_EQ(fit_map_budget(object.get(), UINT64_MAX), full);
		EXPECT_EQ(fit_map_budget(object.get(), minimum), minimum);
		EXPECT_EQ(fit_map_budget(object.get(), UINT64_MAX), minimum);
		bpf_object__for_each_map(map, object.get()) {
			auto* expected = bpf_object__find_map_by_name(floor.get(), bpf_map__name(map));
			ASSERT_NE(expected, nullptr);
			EXPECT_EQ(bpf_map__max_entries(map), bpf_map__max_entries(expected));
		}
	}
}

TEST(BpfMapBudgetTest, TightBudgetPreservesSmallConfiguredCapAndExpandsLargerMaps) {
	BpfObject object(objects::offcpu_fp, "offcpu");
	object.set_max_entries("py_procs", 17);
	const auto limit = object.fit_maps(UINT64_MAX) / 2;
	const auto fitted = object.fit_maps(limit);
	EXPECT_LE(fitted, limit);
	EXPECT_EQ(object.fit_maps(UINT64_MAX), fitted);
	EXPECT_EQ(bpf_map__max_entries(object.map("py_procs")), 17u);
	EXPECT_GT(bpf_map__max_entries(object.map("counts_0")), 64u);
	EXPECT_LT(bpf_map__max_entries(object.map("counts_0")), 65536u);
}

TEST(BpfMapBudgetTest, AccountsForWholePerCpuLruFreelistsWithoutIncreasingTheRequest) {
	const auto cpus = libbpf_num_possible_cpus();
	ASSERT_GT(cpus, 0);
	BpfObject object(objects::offcpu_fp, "offcpu");
	object.set_max_entries("py_procs", 1);
	const auto single = object.fit_maps(UINT64_MAX);
	EXPECT_EQ(bpf_map__max_entries(object.map("py_procs")), 1u);
	object.set_max_entries("py_procs", static_cast<uint32_t>(cpus));
	EXPECT_EQ(object.fit_maps(UINT64_MAX), single);
	object.set_max_entries("py_procs", static_cast<uint32_t>(cpus) + 1);
	EXPECT_GT(object.fit_maps(UINT64_MAX), single);
}

TEST(BpfMapBudgetTest, ScalingUsesWideProductsAndRejectsUnboundedStorage) {
	BpfObject object(objects::offcpu_fp, "offcpu");
	object.set_max_entries("counts_0", UINT32_MAX);
	const auto limit = object.fit_maps(UINT64_MAX) - 1;
	const auto fitted = object.fit_maps(limit);
	EXPECT_LE(fitted, limit);
	EXPECT_EQ(object.fit_maps(UINT64_MAX), fitted);
	const auto count = bpf_map__max_entries(object.map("counts_0"));
	EXPECT_GT(count, UINT32_MAX / 2);
	EXPECT_LT(count, UINT32_MAX);
	BpfObject unbounded(objects::offcpu_fp_ts, "offcpu");
	EXPECT_THROW(unbounded.fit_maps(UINT64_MAX), Error);
}
}  // namespace
}  // namespace etrace::agent::offcpu
