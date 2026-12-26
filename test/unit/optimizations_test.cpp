#include <gtest/gtest.h>

#include <cstring>
#include <map>
#include <string>
#include <vector>

#include "agent/processor/symbolize.h"
#include "analysis/chakra.h"
#include "causality/engine.h"
#include "query/json.h"
#include "query/service.h"
#include "unwind/cpython.h"
#include "unwind/sframe.h"

namespace etrace {
namespace {

namespace v1 = causality::v1;

class FakeMemory final : public unwind::cpython::MemoryReader {
public:
	void put(uint64_t addr, const void* src, size_t len) {
		const auto* bytes = static_cast<const uint8_t*>(src);
		for (size_t i = 0; i < len; ++i) {
			mem_[addr + i] = bytes[i];
		}
	}
	template <class T>
	void put_val(uint64_t addr, T v) {
		put(addr, &v, sizeof(v));
	}
	void put_py_ascii(uint64_t addr, const unwind::cpython::Layout& l, std::string_view s) {
		put_val<uint64_t>(addr + l.unicode_length, s.size());
		// kind=1 (bits 2..4), compact=1 (bit 5), ascii=1 (bit 6)
		uint32_t state = (1u << 2) | (1u << 5) | (1u << 6);
		put_val<uint32_t>(addr + l.unicode_state, state);
		put(addr + l.unicode_ascii_data, s.data(), s.size());
	}
	bool read(uint64_t addr, void* buf, size_t len) const override {
		auto* dst = static_cast<uint8_t*>(buf);
		for (size_t i = 0; i < len; ++i) {
			auto it = mem_.find(addr + i);
			if (it == mem_.end()) {
				return false;
			}
			dst[i] = it->second;
		}
		return true;
	}

private:
	std::map<uint64_t, uint8_t> mem_;
};

TEST(CPythonUnwind, VersionDetectionAndAllSupportedLayouts) {
	EXPECT_EQ(unwind::cpython::detect_version_from_path("/usr/lib/libpython3.12.so.1.0"),
	          (unwind::cpython::PythonVersion{3, 12}));
	EXPECT_EQ(unwind::cpython::detect_version_from_path("/usr/bin/python3.13"),
	          (unwind::cpython::PythonVersion{3, 13}));
	EXPECT_FALSE(unwind::cpython::detect_version_from_path("/usr/lib/libc.so.6").has_value());

	for (uint32_t minor : {10u, 11u, 12u, 13u}) {
		auto layout = unwind::cpython::layout_for({3, minor});
		ASSERT_TRUE(layout.has_value()) << minor;

		FakeMemory mem;
		constexpr uint64_t kRuntime = 0x10000;
		constexpr uint64_t kInterp = 0x20000;
		constexpr uint64_t kTState1 = 0x30000;
		constexpr uint64_t kTState2 = 0x31000;
		constexpr uint64_t kCFrame = 0x32000;
		constexpr uint64_t kFrameLeaf = 0x40000;
		constexpr uint64_t kFrameRoot = 0x41000;
		constexpr uint64_t kCodeLeaf = 0x50000;
		constexpr uint64_t kCodeRoot = 0x51000;
		constexpr uint64_t kStrLeafFn = 0x60000;
		constexpr uint64_t kStrLeafFile = 0x61000;
		constexpr uint64_t kStrRootFn = 0x62000;
		constexpr uint64_t kStrRootFile = 0x63000;

		mem.put_val<uint64_t>(kRuntime + layout->runtime_interpreters_head, kInterp);
		mem.put_val<uint64_t>(kInterp + layout->interp_tstate_head, kTState1);
		mem.put_val<uint64_t>(kTState1 + layout->tstate_native_tid, 111);
		mem.put_val<uint64_t>(kTState1 + layout->tstate_next, kTState2);
		mem.put_val<uint64_t>(kTState2 + layout->tstate_native_tid, 222);
		mem.put_val<uint64_t>(kTState2 + layout->tstate_next, 0);

		if (layout->frame_via_cframe) {
			mem.put_val<uint64_t>(kTState2 + layout->tstate_frame_or_cframe, kCFrame);
			mem.put_val<uint64_t>(kCFrame + layout->cframe_current_frame, kFrameLeaf);
		} else {
			mem.put_val<uint64_t>(kTState2 + layout->tstate_frame_or_cframe, kFrameLeaf);
		}

		const uint64_t tag = layout->frame_code_tag_mask ? 1ULL : 0ULL;
		mem.put_val<uint64_t>(kFrameLeaf + layout->frame_code, kCodeLeaf | tag);
		mem.put_val<uint64_t>(kFrameLeaf + layout->frame_previous, kFrameRoot);
		mem.put_val<uint64_t>(kFrameRoot + layout->frame_code, kCodeRoot | tag);
		mem.put_val<uint64_t>(kFrameRoot + layout->frame_previous, 0);

		mem.put_val<uint64_t>(kCodeLeaf + layout->code_name, kStrLeafFn);
		mem.put_val<uint64_t>(kCodeLeaf + layout->code_filename, kStrLeafFile);
		mem.put_val<uint64_t>(kCodeRoot + layout->code_name, kStrRootFn);
		mem.put_val<uint64_t>(kCodeRoot + layout->code_filename, kStrRootFile);

		mem.put_py_ascii(kStrLeafFn, *layout, "forward");
		mem.put_py_ascii(kStrLeafFile, *layout, "model.py");
		mem.put_py_ascii(kStrRootFn, *layout, "train_step");
		mem.put_py_ascii(kStrRootFile, *layout, "train.py");

		auto frames = unwind::cpython::unwind_thread(mem, kRuntime, *layout, 222);
		ASSERT_EQ(frames.size(), 2u) << minor;
		EXPECT_EQ(frames[0].function, "forward");
		EXPECT_EQ(frames[0].filename, "model.py");
		EXPECT_EQ(frames[1].function, "train_step");
		EXPECT_EQ(frames[1].filename, "train.py");
	}
}

TEST(SFrameUnwind, ParsesV2X86TableAndRejectsBadMagic) {
	struct Header {
		uint16_t magic = unwind::kSFrameMagic;
		uint8_t version = unwind::kSFrameVersion2;
		uint8_t flags = 0;
		uint8_t abi_arch = 3;  // AMD64 little-endian
		int8_t cfa_fixed_fp_offset = 0;
		int8_t cfa_fixed_ra_offset = -8;
		uint8_t auxhdr_len = 0;
		uint32_t num_fdes = 1;
		uint32_t num_fres = 1;
		uint32_t fre_len = 4;
		uint32_t fdeoff = 0;
		uint32_t freoff = 20;
	} hdr;
	struct Fde {
		int32_t func_start_address = 0x100;
		uint32_t func_size = 0x20;
		uint32_t func_start_fre_off = 0;
		uint32_t func_num_fres = 1;
		uint8_t func_info = 0;  // FRE_TYPE_ADDR1
		uint8_t func_rep_size = 0;
		uint16_t pad = 0;
	} fde;
	// FRE: addr_off=0 (1B), info: base_reg=1 (SP), num_offsets=2, off_size=0 (int8) => 1 | (2<<1) | (0<<5) = 5
	// offsets: cfa_offset=16, fp_offset=-16
	uint8_t fre[4] = {0, 5, 16, static_cast<uint8_t>(-16)};

	std::string buf(sizeof(hdr) + sizeof(fde) + sizeof(fre), '\0');
	std::memcpy(buf.data(), &hdr, sizeof(hdr));
	std::memcpy(buf.data() + sizeof(hdr), &fde, sizeof(fde));
	std::memcpy(buf.data() + sizeof(hdr) + sizeof(fde), fre, sizeof(fre));

	auto rows = unwind::parse_sframe(buf, 0x400000, unwind::Arch::x86_64);
	ASSERT_EQ(rows.size(), 2u);
	EXPECT_EQ(rows[0].pc, 0x400100u);
	EXPECT_EQ(rows[0].cfa, unwind::CFAKind::sp);
	EXPECT_EQ(rows[0].cfa_offset, 16);
	EXPECT_EQ(rows[0].ra.kind, unwind::RuleKind::offset);
	EXPECT_EQ(rows[0].ra.offset, -8);
	EXPECT_EQ(rows[0].fp.kind, unwind::RuleKind::offset);
	EXPECT_EQ(rows[0].fp.offset, -16);
	EXPECT_EQ(rows[1].pc, 0x400120u);
	EXPECT_EQ(rows[1].cfa, unwind::CFAKind::none);

	buf[0] = 0;
	EXPECT_TRUE(unwind::parse_sframe(buf, 0x400000, unwind::Arch::x86_64).empty());
}

TEST(ChakraExport, ExportsSemanticDependenciesAndNodeTypes) {
	v1::Diagnosis diag;
	diag.set_tenant("t1");
	diag.set_job_id("job-1");
	diag.set_status("COMPLETE");
	diag.set_clock_quality("calibrated");
	diag.set_graph_revision(3);

	auto* n1 = diag.add_nodes();
	n1->mutable_event()->set_source_instance("gpu0");
	n1->mutable_event()->set_sequence(1);
	n1->set_host("h1");
	n1->set_provider("cupti");
	n1->set_kind("activity");
	n1->set_operation("gemm_kernel");
	n1->mutable_begin()->set_domain("monotonic");
	n1->mutable_begin()->set_raw_ns(1000);
	n1->mutable_end()->set_domain("monotonic");
	n1->mutable_end()->set_raw_ns(6000);

	auto* n2 = diag.add_nodes();
	n2->mutable_event()->set_source_instance("nccl0");
	n2->mutable_event()->set_sequence(2);
	n2->set_host("h1");
	n2->set_provider("nccl");
	n2->set_kind("collective");
	n2->set_operation("AllReduce");
	n2->set_rank(0);
	n2->set_slack_ns(0);
	n2->mutable_begin()->set_domain("monotonic");
	n2->mutable_begin()->set_raw_ns(6000);
	n2->mutable_end()->set_domain("monotonic");
	n2->mutable_end()->set_raw_ns(16000);

	auto* e1 = diag.add_edges();
	*e1->mutable_prerequisite() = n1->event();
	*e1->mutable_dependent() = n2->event();
	e1->set_grade(v1::SEMANTIC);

	// Non-SEMANTIC edges must not become ctrl_deps.
	auto* e2 = diag.add_edges();
	*e2->mutable_prerequisite() = n2->event();
	*e2->mutable_dependent() = n1->event();
	e2->set_grade(v1::OBSERVED);

	auto json = query::Json::parse(causality::export_chakra_et_json(diag));
	EXPECT_EQ(json["schema"], "1.0.2-chakra.0.0.4");
	ASSERT_EQ(json["nodes"].size(), 2u);
	EXPECT_EQ(json["nodes"][0]["type"], "COMP_NODE");
	EXPECT_EQ(json["nodes"][0]["duration_micros"], 5);
	EXPECT_TRUE(json["nodes"][0]["ctrl_deps"].empty());
	EXPECT_EQ(json["nodes"][1]["type"], "COMM_COLL_NODE");
	EXPECT_EQ(json["nodes"][1]["duration_micros"], 10);
	ASSERT_EQ(json["nodes"][1]["ctrl_deps"].size(), 1u);
	EXPECT_EQ(json["nodes"][1]["ctrl_deps"][0], 1);
}

TEST(ClassIntervention, CozVirtualSpeedupAppliesAcrossMatchingOperations) {
	v1::WindowInput input;
	input.set_tenant("t");
	input.set_job_id("j");
	input.set_revision(1);
	input.set_begin_ns(0);
	input.set_end_ns(10000);

	auto add_kernel = [&](uint64_t seq, int64_t s, int64_t e, uint64_t prev_seq) {
		auto* ev = input.add_events();
		ev->set_schema_version(1);
		ev->mutable_id()->set_source_instance("gpu");
		ev->mutable_id()->set_sequence(seq);
		ev->set_host_id("h1");
		ev->set_job_id("j");
		ev->set_provider("cupti");
		ev->mutable_actor()->set_kind("gpu_stream");
		ev->mutable_actor()->set_opaque_id("s0");
		ev->mutable_actor()->set_scope("h1");
		ev->mutable_actor()->set_generation(1);
		ev->mutable_stamp()->set_domain("monotonic");
		ev->mutable_stamp()->set_raw_ns(s);
		ev->mutable_stamp()->set_normalized_ns(s);
		ev->mutable_stamp()->set_uncertainty_ns(0);
		ev->mutable_stamp()->set_calibration_epoch(1);
		auto* act = ev->mutable_activity();
		act->set_activity_kind("gemm");
		act->set_stream_sequence(seq);
		act->set_predecessors_complete(true);
		act->mutable_end()->set_domain("monotonic");
		act->mutable_end()->set_raw_ns(e);
		act->mutable_end()->set_normalized_ns(e);
		act->mutable_end()->set_uncertainty_ns(0);
		act->mutable_end()->set_calibration_epoch(1);
		auto* res = ev->add_resources();
		res->set_kind("cuda_stream");
		res->set_opaque_id("s0");
		res->set_scope("h1");
		res->set_generation(1);
		if (prev_seq) {
			auto* dep = ev->add_dependencies();
			dep->mutable_prerequisite()->set_source_instance("gpu");
			dep->mutable_prerequisite()->set_sequence(prev_seq);
			dep->set_relation(v1::CUDA_STREAM_ORDER);
			*dep->mutable_resource() = *res;
		}
	};
	add_kernel(1, 100, 1100, 0);   // 1000 ns
	add_kernel(2, 1100, 3100, 1);  // 2000 ns
	input.mutable_target()->set_source_instance("gpu");
	input.mutable_target()->set_sequence(2);

	v1::Intervention change;
	change.set_match_operation("gemm");
	change.set_speedup_percent(50);

	auto sim = causality::simulate(input, {change}, true);
	EXPECT_EQ(sim.status(), "fixed_dag_prediction");
	EXPECT_EQ(sim.predicted_baseline_ns(), 3000u);
	EXPECT_EQ(sim.scenario_ns(), 1500u);
	EXPECT_EQ(sim.benefit_ns(), 1500u);
}

TEST(WPerfCauses, CascadedImpactAggregatesAcrossPathsSharingRoot) {
	storage::ChainValue a;
	a.comm = "worker1";
	a.stack = {"futex_wait"};
	a.chain = {storage::Hop{
	        .comm = "holder", .pid = 1, .wake_stack = {"mutex_unlock"}, .wait_stack = {"io_wait"}, .wait_ns = 500}};
	a.total_ns = 1000;
	a.count = 1;

	storage::ChainValue b = a;
	b.comm = "worker2";
	b.total_ns = 2000;
	b.chain[0].wait_ns = 2000;

	auto causes = query::collapse_causes({a, b}, 10);
	ASSERT_EQ(causes.size(), 2u);
	// worker1 contributed 500 (capped by hop wait) + worker2 contributed 2000 = 2500 cascaded impact on holder:
	// io_wait
	EXPECT_EQ(causes[0].cascaded_impact_ns, 2500u);
	EXPECT_EQ(causes[1].cascaded_impact_ns, 2500u);
}

class StubResolver final : public symbol::Resolver {
public:
	symbol::Resolved kernel(uint64_t addr) override {
		if (addr == 0x1) {
			return {"futex_wait_queue", "[kernel]"};
		}
		return {"", "[kernel]"};
	}
	symbol::Resolved user(uint32_t, uint64_t addr) override {
		switch (addr) {
			case 0x10:
				return {"cudaStreamSynchronize", "libcudart.so.12"};
			case 0x20:
				return {"_PyEval_EvalFrameDefault", "libpython3.12.so"};
			case 0x30:
				return {"main", "python3"};
			default:
				return {"", ""};
		}
	}
};

TEST(SymbolizePython, SplicesPythonFramesAtEvalLoop) {
	agent::symbolize::Processor proc(std::make_unique<StubResolver>());
	model::Batch b;
	model::OffCPUSample s;
	s.task = {100, 100, "python3", "", {}};
	// Innermost -> outermost: kernel -> cuda -> _PyEval_EvalFrameDefault -> main,
	// with pre-resolved Python frames appended by offcpu::Source.
	s.stack = {
	        {0x1, "", "", model::FrameKind::kernel},
	        {0x10, "", "", model::FrameKind::user},
	        {0x20, "", "", model::FrameKind::user},
	        {0x30, "", "", model::FrameKind::user},
	        {0, "forward", "nn/model.py", model::FrameKind::user},
	        {0, "train_step", "train.py", model::FrameKind::user},
	};
	b.offcpu.push_back(std::move(s));

	proc.process(b);
	const auto& st = b.offcpu.front().stack;
	ASSERT_EQ(st.size(), 6u);
	EXPECT_EQ(st[0].function, "futex_wait_queue");
	EXPECT_EQ(st[1].function, "cudaStreamSynchronize");
	EXPECT_EQ(st[2].function, "forward");
	EXPECT_EQ(st[2].module, "nn/model.py");
	EXPECT_EQ(st[3].function, "train_step");
	EXPECT_EQ(st[3].module, "train.py");
	EXPECT_EQ(st[4].function, "_PyEval_EvalFrameDefault");
	EXPECT_EQ(st[5].function, "main");
}

}  // namespace
}  // namespace etrace
