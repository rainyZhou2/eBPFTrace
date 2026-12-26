#include <bpf/btf.h>
#include <gtest/gtest.h>

#include <cstddef>
#include <map>

#include "agent/source/offcpu/decode.h"
#include "agent/source/offcpu/unwinder.h"

namespace etrace {
namespace {

using namespace agent::offcpu;

size_t btf_size(const btf* b, const char* name) {
	int id = btf__find_by_name_kind(b, name, BTF_KIND_STRUCT);
	if (id < 0) {
		ADD_FAILURE() << name << " not in BTF";
		return 0;
	}
	return btf__type_by_id(b, static_cast<__u32>(id))->size;
}

void check_gpu_wait(const btf* b) {
	int id = btf__find_by_name_kind(b, "gpu_wait", BTF_KIND_STRUCT);
	ASSERT_GT(id, 0);
	auto* t = btf__type_by_id(b, static_cast<__u32>(id));
	ASSERT_EQ(t->size, sizeof(RawGpuWait));
	std::map<std::string, size_t> offsets;
	for (int i = 0; i < btf_vlen(t); ++i) {
		auto& field = btf_members(t)[i];
		offsets.emplace(btf__name_by_offset(b, field.name_off), field.offset / 8);
	}
	EXPECT_EQ(offsets.at("stream"), offsetof(RawGpuWait, stream));
	EXPECT_EQ(offsets.at("kernel"), offsetof(RawGpuWait, kernel));
	EXPECT_EQ(offsets.at("launches"), offsetof(RawGpuWait, launches));
	EXPECT_EQ(offsets.at("kernel_kind"), offsetof(RawGpuWait, kernel_kind));
	EXPECT_EQ(offsets.at("nccl_op"), offsetof(RawGpuWait, nccl_op));
	EXPECT_EQ(offsets.at("chain"), offsetof(RawGpuWait, chain));
}

// The raw structs are copied byte for byte out of BPF maps, so their sizes
// must match the program's BTF.
TEST(Layout, MatchesBPF) {
	btf* b = btf__parse(ETRACE_BPF_FP_OBJECT, nullptr);
	ASSERT_NE(b, nullptr) << "bpf object not built";
	std::map<const char*, size_t> sizes{{"hop", sizeof(RawHop)},
	                                    {"chain", sizeof(RawChain)},
	                                    {"offcpu_key", sizeof(RawKey)},
	                                    {"offcpu_val", sizeof(RawVal)},
	                                    {"stack", sizeof(RawStack)},
	                                    {"py_stack", sizeof(RawPyStack)},
	                                    {"py_tstate_cfg", sizeof(RawPyTStateCfg)},
	                                    {"start_rec", sizeof(RawStart)},
	                                    {"handle_key", sizeof(RawHandleKey)},
	                                    {"kernel_name", sizeof(RawKernelName)}};
	for (const auto& [name, size] : sizes) {
		EXPECT_EQ(btf_size(b, name), size) << name;
	}
	// struct event only reaches BTF through a ring buffer reservation, so
	// it is checked as its fixed header plus the chain.
	EXPECT_EQ(sizeof(RawEvent), 120 + btf_size(b, "chain"));
	check_gpu_wait(b);
	btf__free(b);

	b = btf__parse(ETRACE_BPF_DWARF_OBJECT, nullptr);
	ASSERT_NE(b, nullptr);
	check_gpu_wait(b);
	EXPECT_EQ(btf_size(b, "unwind_row"), sizeof(unwinder::Row));
	EXPECT_EQ(btf_size(b, "unwind_mapping"), sizeof(unwinder::Mapping));
	EXPECT_EQ(btf_size(b, "proc_unwind"), sizeof(unwinder::Proc));
	btf__free(b);

	// The task storage objects share the raw structs and add the records
	// of the dump_waits iterator, which reuse start_rec and gpu_wait.
	for (const char* path : {ETRACE_BPF_FP_TS_OBJECT, ETRACE_BPF_DWARF_TS_OBJECT}) {
		b = btf__parse(path, nullptr);
		ASSERT_NE(b, nullptr) << path;
		EXPECT_EQ(btf_size(b, "start_rec"), sizeof(RawStart)) << path;
		EXPECT_EQ(btf_size(b, "chain"), sizeof(RawChain)) << path;
		EXPECT_EQ(btf_size(b, "offcpu_key"), sizeof(RawKey)) << path;
		EXPECT_GT(btf_size(b, "task_hot"), 0u) << path;
		EXPECT_GT(btf_size(b, "task_gpu"), 0u) << path;
		check_gpu_wait(b);
		btf__free(b);
	}
}

}  // namespace
}  // namespace etrace
