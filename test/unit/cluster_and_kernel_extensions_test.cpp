#include <gtest/gtest.h>

#include <linux/futex.h>
#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>
#include "process_scope_fixture.h"

#include <algorithm>
#include <filesystem>
#include <string>
#include <vector>

#include "agent/fact_runtime.h"
#include "agent/policy/cluster_profile.h"
#include "agent/processor/symbolize.h"
#include "agent/source/linux/abi.h"
#include "agent/source/linux/decoder.h"
#include "agent/source/linux/source.h"
#include "agent/source/offcpu/gpu.h"
#include "agent/source/offcpu/options.h"
#include "analysis/probe_plan.h"
#include "causality/engine.h"
#include "platform/config.h"
#include "unwind/cpython.h"

namespace etrace {
namespace {

namespace v1 = causality::v1;

class VectorEventSink final : public causality::IEventSink {
public:
	causality::Status emit(v1::Event event) override {
		events.push_back(std::move(event));
		return causality::Status::Ok();
	}
	causality::Status flush(std::stop_token) override { return causality::Status::Ok(); }

	std::vector<v1::Event> events;
};

bool has_res(const v1::Event& e, std::string_view kind, std::string_view val = {}) {
	return std::ranges::any_of(e.resources(), [&](const auto& r) {
		return r.kind() == kind && (val.empty() || r.opaque_id() == val);
	});
}

void normalize_window(v1::WindowInput& win) {
	std::map<std::string, uint64_t> seq_by_source;
	for (auto& e : *win.mutable_events()) {
		e.mutable_id()->set_sequence(++seq_by_source[e.id().source_instance()]);
		e.mutable_stamp()->set_normalized_ns(static_cast<int64_t>(e.stamp().raw_ns()));
		e.mutable_stamp()->set_calibration_epoch(1);
		e.mutable_stamp()->set_uncertainty_ns(0);
		if (e.has_wait() && e.wait().has_end()) {
			e.mutable_wait()->mutable_end()->set_normalized_ns(
			        static_cast<int64_t>(e.wait().end().raw_ns()));
			e.mutable_wait()->mutable_end()->set_calibration_epoch(1);
			e.mutable_wait()->mutable_end()->set_uncertainty_ns(0);
		}
		if (e.has_execution() && e.execution().has_end()) {
			e.mutable_execution()->mutable_end()->set_normalized_ns(
			        static_cast<int64_t>(e.execution().end().raw_ns()));
			e.mutable_execution()->mutable_end()->set_calibration_epoch(1);
			e.mutable_execution()->mutable_end()->set_uncertainty_ns(0);
		}
		if (e.has_activity() && e.activity().has_end()) {
			e.mutable_activity()->mutable_end()->set_normalized_ns(
			        static_cast<int64_t>(e.activity().end().raw_ns()));
			e.mutable_activity()->mutable_end()->set_calibration_epoch(1);
			e.mutable_activity()->mutable_end()->set_uncertainty_ns(0);
		}
	}
}

TEST(ClusterProfile, SmallMediumLargePresetsAndExplicitOverrides) {
	using namespace agent::policy;
	EXPECT_EQ(parse_cluster_tier(""), ClusterTier::custom);
	EXPECT_EQ(parse_cluster_tier("small"), ClusterTier::small);
	EXPECT_EQ(parse_cluster_tier("medium"), ClusterTier::medium);
	EXPECT_EQ(parse_cluster_tier("large"), ClusterTier::large);
	EXPECT_FALSE(parse_cluster_tier("xlarge").has_value());

	const auto small = preset_for_tier(ClusterTier::small);
	const auto medium = preset_for_tier(ClusterTier::medium);
	const auto large = preset_for_tier(ClusterTier::large);
	EXPECT_GT(small.events_per_second, medium.events_per_second);
	EXPECT_GT(medium.events_per_second, large.events_per_second);
	EXPECT_LT(large.max_bpf_cpu_ratio, medium.max_bpf_cpu_ratio);
	EXPECT_TRUE(large.require_bpf_measurement);

	// Deterministic jitter bounded by max_jitter.
	const auto j1 = host_probe_jitter("gpu-node-0042", 10s);
	const auto j2 = host_probe_jitter("gpu-node-0042", 10s);
	const auto j3 = host_probe_jitter("gpu-node-0043", 10s);
	EXPECT_EQ(j1, j2);
	EXPECT_GE(j1, Duration(0));
	EXPECT_LE(j1, 10s);
	EXPECT_NE(j1, j3);

	// YAML explicit fields override cluster_tier defaults.
	YAML::Node fact_yaml = YAML::Load(R"(
cluster_tier: large
job_id: train-prod-01
events_per_second: 4200
)");
	agent::FactOptions fact_opts;
	config::decode(fact_yaml, fact_opts, "causality");
	EXPECT_EQ(fact_opts.events_per_second, 4200u);
	EXPECT_EQ(fact_opts.max_active_sources, 4u);
	EXPECT_DOUBLE_EQ(fact_opts.max_bpf_cpu_ratio, 0.015);
	EXPECT_TRUE(fact_opts.require_bpf_measurement);

	YAML::Node off_yaml = YAML::Load(R"(
cluster_tier: medium
sample_percent: 75
)");
	agent::offcpu::Options off_opts;
	config::decode(off_yaml, off_opts, "offcpu");
	off_opts.validate();
	EXPECT_EQ(off_opts.sample_percent, 75);
	EXPECT_EQ(off_opts.max_events_per_interval, 10000);
	EXPECT_TRUE(off_opts.policy.enabled);
	EXPECT_DOUBLE_EQ(off_opts.gpu.max_launch_rate, 50000.0);
}

TEST(GpuAndRdmaExtensions, StreamWaitEventRdmaFramesAndNvidiaPostEventIrq) {
	using namespace agent::offcpu;
	EXPECT_EQ(gpu::match_api("cuStreamWaitEvent"), 0u);
	EXPECT_EQ(gpu::match_api("cudaStreamWaitEvent"), 0u);

	const auto cq_api = static_cast<uint8_t>(gpu::match_api("ibv_get_cq_event"));
	const auto mr_api = static_cast<uint8_t>(gpu::match_api("ibv_reg_dmabuf_mr"));
	ASSERT_NE(cq_api, 0u);
	ASSERT_NE(mr_api, 0u);
	EXPECT_EQ(gpu::api_name(cq_api), "ibv_get_cq_event");
	EXPECT_EQ(gpu::api_name(mr_api), "ibv_reg_dmabuf_mr");

	const auto rdma_stack = gpu::frames(gpu::Wait{cq_api, 0, 0, 0}, "");
	ASSERT_EQ(rdma_stack.size(), 1u);
	EXPECT_EQ(rdma_stack[0].module, gpu::kRdmaModule);
	EXPECT_EQ(rdma_stack[0].function, "ibv_get_cq_event");

	// NVIDIA driver 580+ wakes cuda-EvtHandlr from nv_post_event [nvidia].
	struct PassthroughResolver final : symbol::Resolver {
		symbol::Resolved kernel(uint64_t) override { return {"nv_post_event [nvidia]", "[kernel]"}; }
		symbol::Resolved user(uint32_t, uint64_t) override { return {"", ""}; }
	};
	agent::symbolize::Processor proc(std::make_unique<PassthroughResolver>(), nullptr);
	model::Batch batch;
	model::OffCPUSample sample;
	sample.task = {100, 100, "python3", "", {}};
	sample.chain.push_back(model::Hop{
	        .task = {0, 0, "[hardirq]", "", {}},
	        .wake_stack = {model::Frame{0xffffffffc0100000ULL, "", "", model::FrameKind::kernel}},
	});
	batch.offcpu.push_back(std::move(sample));
	proc.process(batch);
	EXPECT_EQ(batch.offcpu[0].chain[0].task.comm, "[gpu]");
}

TEST(LinuxAndGpuCausality, PrivateFutexWordPairingWithoutAddressLeak) {
	VectorEventSink sink;
	etrace::testing::ProcessScopeFixture proc(20, 21, 1000000000);
	agent::linux_source::Decoder dec(
	        {.host_id = "h1", .job_id = "j1", .proc_root = proc.root.path(), .max_events_per_second = 10000}, sink);
	dec.configure(1, 10000);

	constexpr uint64_t kSecretUaddr = 0x7ffedeadbeefULL;
	// Thread 21 blocks on private futex word; Thread 22 wakes it at t=150..160.
	dec.consume({.ts = 100,
	             .start = 1000000000ULL,
	             .object = kSecretUaddr,
	             .value = FUTEX_WAIT_PRIVATE,
	             .tgid = 20,
	             .tid = 21,
	             .kind = LS_FUTEX});
	dec.consume({.ts = 150,
	             .start = 1000000000ULL,
	             .object = kSecretUaddr,
	             .value = FUTEX_WAKE_PRIVATE,
	             .tgid = 20,
	             .tid = 22,
	             .kind = LS_FUTEX});
	dec.consume({.ts = 160,
	             .start = 1000000000ULL,
	             .object = 0,
	             .value = 1,
	             .tgid = 20,
	             .tid = 22,
	             .kind = LS_FUTEX_END});
	dec.consume({.ts = 180,
	             .start = 1000000000ULL,
	             .object = 0,
	             .value = 0,
	             .tgid = 20,
	             .tid = 21,
	             .kind = LS_FUTEX_END});

	ASSERT_EQ(sink.events.size(), 2u);
	for (const auto& ev : sink.events) {
		EXPECT_EQ(ev.DebugString().find("deadbeef"), std::string::npos);
		EXPECT_EQ(ev.DebugString().find(std::to_string(kSecretUaddr)), std::string::npos);
		EXPECT_TRUE(has_res(ev, "futex_word"));
	}

	v1::WindowInput win;
	win.set_tenant("t");
	win.set_job_id("j1");
	win.set_begin_ns(1);
	win.set_end_ns(500);
	win.set_revision(1);
	for (const auto& ev : sink.events)
		*win.add_events() = ev;
	normalize_window(win);
	*win.mutable_target() = win.events(1).id();

	const auto diag = causality::solve(win);
	EXPECT_TRUE(std::ranges::any_of(diag.edges(), [](const auto& edge) {
		return edge.rule() == "R-FUTEX-01/1" && edge.grade() == v1::OBSERVED &&
		       edge.reason() == "verified_futex_word_wake";
	})) << diag.DebugString();
}

TEST(LinuxAndGpuCausality, KernelMmapLockPageCacheNvidiaUvmIoUringAndTcpSendCausality) {
	VectorEventSink sink;
	etrace::testing::ProcessScopeFixture proc(30, 31, 1000000000);
	agent::linux_source::Decoder dec(
	        {.host_id = "h1", .job_id = "j1", .proc_root = proc.root.path(), .max_events_per_second = 20000}, sink);
	dec.configure(1, 20000);

	// 1. Page fault containing mmap_lock contention + page cache folio wait + writeback throttle.
	dec.consume({.ts = 100, .start = 1000000000ULL, .tgid = 30, .tid = 31, .kind = LS_FAULT});
	dec.consume({.ts = 110,
	             .start = 1000000000ULL,
	             .object = 0xffff888012340000ULL,
	             .value = 2 /* LCB_F_READ */,
	             .tgid = 30,
	             .tid = 31,
	             .kind = LS_KLOCK_WAIT,
	             .flags = LS_MMAP_LOCK});
	dec.consume({.ts = 130,
	             .start = 1000000000ULL,
	             .object = 0xffff888012340000ULL,
	             .value = 0,
	             .tgid = 30,
	             .tid = 31,
	             .kind = LS_KLOCK_END});
	dec.consume({.ts = 140,
	             .start = 1000000000ULL,
	             .object = 0xffffea0001112200ULL,
	             .value = 0 /* PG_locked */,
	             .tgid = 30,
	             .tid = 31,
	             .kind = LS_PCACHE_WAIT});
	dec.consume({.ts = 180,
	             .start = 1000000000ULL,
	             .object = 0xffffea0001112200ULL,
	             .value = 0,
	             .tgid = 30,
	             .tid = 31,
	             .kind = LS_PCACHE_END});
	dec.consume({.ts = 190,
	             .start = 1000000000ULL,
	             .object = 4096,
	             .value = 2048,
	             .tgid = 30,
	             .tid = 31,
	             .kind = LS_WRITEBACK_WAIT});
	dec.consume({.ts = 200,
	             .start = 1000000000ULL,
	             .value = 4 /* VM_FAULT_MAJOR */,
	             .tgid = 30,
	             .tid = 31,
	             .kind = LS_FAULT_END});

	// 2. NVIDIA RM ioctl + UVM ioctl & UVM replayable fault batch.
	dec.consume({.ts = 210,
	             .start = 1000000000ULL,
	             .object = 0x4a /* NV_ESC_RM_VID_HEAP_CONTROL */,
	             .tgid = 30,
	             .tid = 31,
	             .kind = LS_NV_IOCTL});
	dec.consume({.ts = 240,
	             .start = 1000000000ULL,
	             .object = 0x4a,
	             .value = 0,
	             .tgid = 30,
	             .tid = 31,
	             .kind = LS_NV_IOCTL_END});
	dec.consume({.ts = 250, .object = 0xffff888099990000ULL, .cpu = 2, .kind = LS_UVM_FAULT});
	dec.consume({.ts = 280, .object = 0xffff888099990000ULL, .cpu = 2, .kind = LS_UVM_FAULT_END});

	// 3. io_uring submit -> cqring_wait sleep -> async completion -> wakeup.
	dec.consume({.ts = 300,
	             .start = 1000000000ULL,
	             .object = 0xffff888077770000ULL,
	             .value = 22 /* IORING_OP_READ */,
	             .tgid = 30,
	             .tid = 31,
	             .kind = LS_URING_SUBMIT,
	             .sequence = 99});
	dec.consume({.ts = 305, .start = 1000000000ULL, .tgid = 30, .tid = 31, .cpu = 1, .kind = LS_IN});
	dec.consume({.ts = 310,
	             .start = 1000000000ULL,
	             .object = 0xffff888077770000ULL,
	             .value = 1,
	             .tgid = 30,
	             .tid = 31,
	             .kind = LS_URING_WAIT});
	dec.consume({.ts = 315, .start = 1000000000ULL, .tgid = 30, .tid = 31, .cpu = 1, .kind = LS_SLEEP});
	dec.consume(
	        {.ts = 340, .object = 0xffff888077770000ULL, .value = 4096, .kind = LS_URING_COMPLETE, .sequence = 99});
	dec.consume({.ts = 345, .start = 1000000000ULL, .tgid = 30, .tid = 31, .cpu = 1, .kind = LS_WAKE});

	// 4. TCP send wait (ZeroWindow) with retransmit + epoll_wait with ready socket cookie + RDMA reg_mr.
	dec.consume({.ts = 400,
	             .start = 1000000000ULL,
	             .object = 777,
	             .value = 50,
	             .tgid = 30,
	             .tid = 31,
	             .kind = LS_TCP_SEND_WAIT,
	             .flags = LS_TCP_ZERO_WND});
	dec.consume({.ts = 420, .object = 777, .value = 50, .kind = LS_TCP_RETRANSMIT});
	dec.consume({.ts = 450,
	             .start = 1000000000ULL,
	             .object = 777,
	             .value = 0,
	             .tgid = 30,
	             .tid = 31,
	             .kind = LS_TCP_SEND_END});
	dec.consume({.ts = 460, .start = 1000000000ULL, .object = 9, .tgid = 30, .tid = 31, .kind = LS_EPOLL_WAIT});
	dec.consume({.ts = 480,
	             .start = 1000000000ULL,
	             .object = 888,
	             .value = 1,
	             .tgid = 30,
	             .tid = 31,
	             .kind = LS_EPOLL_END});
	dec.consume({.ts = 490,
	             .start = 1000000000ULL,
	             .object = 0x7f0010000000ULL,
	             .tgid = 30,
	             .tid = 31,
	             .kind = LS_RDMA_REG_MR,
	             .sequence = 1048576});
	dec.consume({.ts = 510, .start = 1000000000ULL, .value = 0, .tgid = 30, .tid = 31, .kind = LS_RDMA_REG_MR_END});

	EXPECT_TRUE(std::ranges::any_of(sink.events,
	                                [](const auto& e) { return has_res(e, "rm_escape", "rm_vid_heap_control"); }));
	EXPECT_TRUE(std::ranges::any_of(sink.events, [](const auto& e) { return has_res(e, "gpu_uvm_fault"); }));
	EXPECT_TRUE(std::ranges::any_of(sink.events,
	                                [](const auto& e) { return has_res(e, "tcp_send_stall", "zero_window"); }));
	EXPECT_TRUE(std::ranges::any_of(sink.events,
	                                [](const auto& e) { return has_res(e, "epoll_ready_socket", "888"); }));
	EXPECT_TRUE(
	        std::ranges::any_of(sink.events, [](const auto& e) { return has_res(e, "rdma_mr_bytes", "1048576"); }));

	// Solve on page_fault target -> verifies R-LOCK-KERN-01/1 and R-VM-02/1.
	v1::WindowInput win;
	win.set_tenant("t");
	win.set_job_id("j1");
	win.set_begin_ns(1);
	win.set_end_ns(600);
	win.set_revision(1);
	for (const auto& ev : sink.events)
		*win.add_events() = ev;
	normalize_window(win);

	auto find_ev = [&](std::string_view res_kind) {
		for (const auto& ev : win.events()) {
			if (has_res(ev, res_kind))
				return ev.id();
		}
		return v1::EventId{};
	};

	*win.mutable_target() = find_ev("page_fault");
	const auto fault_diag = causality::solve(win);
	EXPECT_TRUE(std::ranges::any_of(fault_diag.edges(), [](const auto& edge) {
		return edge.rule() == "R-LOCK-KERN-01/1" && edge.grade() == v1::OBSERVED;
	})) << fault_diag.DebugString();
	EXPECT_TRUE(std::ranges::any_of(fault_diag.edges(), [](const auto& edge) {
		return edge.rule() == "R-VM-02/1" && edge.grade() == v1::OBSERVED;
	})) << fault_diag.DebugString();

	// Solve on io_uring sleep wait -> verifies R-URING-01/1.
	*win.mutable_target() = find_ev("io_uring_ring");
	for (const auto& ev : win.events()) {
		if (ev.has_wait() && has_res(ev, "io_uring_ring"))
			*win.mutable_target() = ev.id();
	}
	const auto uring_diag = causality::solve(win);
	EXPECT_TRUE(std::ranges::any_of(uring_diag.edges(), [](const auto& edge) {
		return edge.rule() == "R-URING-01/1" && edge.grade() == v1::OBSERVED;
	})) << uring_diag.DebugString();

	// Solve on TCP send wait -> verifies R-TCP-02/1.
	*win.mutable_target() = find_ev("tcp_send_wait");
	const auto tcp_diag = causality::solve(win);
	EXPECT_TRUE(std::ranges::any_of(tcp_diag.edges(), [](const auto& edge) {
		return edge.rule() == "R-TCP-02/1" && edge.grade() == v1::OBSERVED;
	})) << tcp_diag.DebugString();
}

TEST(LinuxAndGpuCausality, ProbePlannerSelectsScopedNewCapabilities) {
	agent::linux_source::Source source(0);
	const auto caps = source.capabilities();
	v1::Event snap;
	snap.set_host_id("node-1");
	snap.set_provider(caps.provider);
	for (auto c : caps.sources) {
		c.clear_unavailable_reason();
		c.set_active(c.name() == "sched_base");
		c.set_configurable(!c.active());
		*snap.mutable_capabilities()->add_sources() = std::move(c);
	}
	for (auto [gap, expected] : {
	             std::pair{"missing_nvidia_rm_ioctl", "nvidia_driver"},
	             {"missing_gpu_uvm_fault", "gpu_uvm"},
	             {"missing_kernel_lock_contention", "kernel_lock"},
	             {"missing_page_cache_wait", "page_cache"},
	             {"missing_io_uring_completion", "io_uring"},
	             {"missing_tcp_send_or_epoll", "net_epoll"},
	             {"missing_rdma_verbs", "rdma_verbs"},
	     }) {
		const auto plan = causality::plan_probes(snap, {gap}, 2000, 8, 30);
		ASSERT_EQ(plan.sources_size(), 1) << gap;
		EXPECT_EQ(plan.sources(0), expected);
	}
}

TEST(LinuxAndGpuCausality, SolverAutoFollowupEmitsScopedPlansForAllNewProbeGroups) {
	agent::linux_source::Source source(0);
	const auto caps = source.capabilities();

	auto make_base_window = [&]() {
		v1::WindowInput win;
		win.set_tenant("t");
		win.set_job_id("j-auto");
		win.set_begin_ns(1);
		win.set_end_ns(1000);
		win.set_revision(1);

		auto* cap = win.add_events();
		cap->set_host_id("node-gpu");
		cap->set_job_id("j-auto");
		cap->set_provider(caps.provider);
		cap->set_schema_version(1);
		cap->mutable_id()->set_source_instance("cap");
		cap->mutable_stamp()->set_domain("monotonic");
		cap->mutable_stamp()->set_raw_ns(10);
		for (auto c : caps.sources) {
			c.clear_unavailable_reason();
			c.set_active(c.name() == "sched_base");
			c.set_configurable(!c.active());
			*cap->mutable_capabilities()->add_sources() = std::move(c);
		}
		return win;
	};

	auto solve_opaque_wait_with_resource = [&](std::string_view res_kind) {
		auto win = make_base_window();
		auto* w = win.add_events();
		w->set_host_id("node-gpu");
		w->set_job_id("j-auto");
		w->set_provider("etrace-linux");
		w->set_schema_version(1);
		w->mutable_id()->set_source_instance("wait");
		w->mutable_stamp()->set_domain("monotonic");
		w->mutable_stamp()->set_raw_ns(100);
		w->mutable_actor()->set_kind("thread");
		w->mutable_actor()->set_scope("node-gpu");
		w->mutable_actor()->set_opaque_id("100:100");
		w->mutable_actor()->set_generation(1);
		auto* wc = w->mutable_wait();
		wc->set_wait_id("w1");
		wc->set_mode(v1::OPAQUE);
		wc->set_outcome(v1::SATISFIED);
		wc->mutable_end()->set_domain("monotonic");
		wc->mutable_end()->set_raw_ns(200);
		if (!res_kind.empty()) {
			auto* r = w->add_resources();
			r->set_kind(std::string(res_kind));
			r->set_scope("node-gpu");
			r->set_opaque_id("tok1");
			r->set_generation(1);
		}
		normalize_window(win);
		*win.mutable_target() = win.events(1).id();
		return causality::solve(win);
	};

	// Bare opaque wait without domain evidence must not trigger spurious probes.
	EXPECT_FALSE(solve_opaque_wait_with_resource("").has_suggested_probe_plan());

	for (auto [res_kind, expected_probe] : {
	             std::pair{"nvidia_device", "nvidia_driver"},
	             {"gpu_uvm_domain", "gpu_uvm"},
	             {"mmap_lock", "kernel_lock"},
	             {"folio_token", "page_cache"},
	             {"io_uring_ring", "io_uring"},
	             {"tcp_send_wait", "net_epoll"},
	             {"epoll_wait", "net_epoll"},
	             {"rdma_cq_wait", "rdma_verbs"},
	     }) {
		const auto diag = solve_opaque_wait_with_resource(res_kind);
		ASSERT_TRUE(diag.has_suggested_probe_plan()) << res_kind << ": " << diag.DebugString();
		EXPECT_TRUE(std::ranges::equal(diag.suggested_probe_plan().sources(),
		                               std::vector<std::string>{expected_probe}))
		        << res_kind << " got: " << diag.suggested_probe_plan().DebugString();
	}

	// Host-side cuda_sync without device prefix schedules nvidia_driver + gpu_uvm on that host.
	{
		auto win = make_base_window();
		auto* sync = win.add_events();
		sync->set_host_id("node-gpu");
		sync->set_job_id("j-auto");
		sync->set_provider("etrace-cupti");
		sync->set_schema_version(1);
		sync->mutable_id()->set_source_instance("cupti");
		sync->mutable_stamp()->set_domain("monotonic");
		sync->mutable_stamp()->set_raw_ns(100);
		sync->mutable_activity()->set_activity_kind("cuda_sync");
		sync->mutable_activity()->mutable_end()->set_domain("monotonic");
		sync->mutable_activity()->mutable_end()->set_raw_ns(250);
		normalize_window(win);
		*win.mutable_target() = win.events(1).id();
		const auto diag = causality::solve(win);
		ASSERT_TRUE(diag.has_suggested_probe_plan()) << diag.DebugString();
		std::vector<std::string> got(diag.suggested_probe_plan().sources().begin(),
		                             diag.suggested_probe_plan().sources().end());
		std::ranges::sort(got);
		EXPECT_EQ(got, (std::vector<std::string>{"gpu_uvm", "nvidia_driver"}));
	}

	// Unmatched RDMA_COMPLETION wait schedules rdma_verbs on that host.
	{
		auto win = make_base_window();
		auto* rw = win.add_events();
		rw->set_host_id("node-gpu");
		rw->set_job_id("j-auto");
		rw->set_provider("etrace-verbs");
		rw->set_schema_version(1);
		rw->mutable_id()->set_source_instance("verbs");
		rw->mutable_stamp()->set_domain("monotonic");
		rw->mutable_stamp()->set_raw_ns(100);
		auto* wc = rw->mutable_wait();
		wc->set_wait_id("wr-42");
		wc->set_mode(v1::ALL);
		wc->set_outcome(v1::SATISFIED);
		wc->set_completion_relation(v1::RDMA_COMPLETION);
		wc->mutable_end()->set_domain("monotonic");
		wc->mutable_end()->set_raw_ns(220);
		auto* pr = wc->add_prerequisites();
		pr->set_kind("rdma_wr");
		pr->set_scope("node-gpu");
		pr->set_opaque_id("wr-42");
		pr->set_generation(1);
		normalize_window(win);
		*win.mutable_target() = win.events(1).id();
		const auto diag = causality::solve(win);
		ASSERT_TRUE(diag.has_suggested_probe_plan()) << diag.DebugString();
		EXPECT_TRUE(std::ranges::equal(diag.suggested_probe_plan().sources(),
		                               std::vector<std::string>{"rdma_verbs"}));
	}
}

class SparseMemory final : public unwind::cpython::MemoryReader {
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
	void put_ascii(uint64_t addr, const unwind::cpython::Layout& l, std::string_view s) {
		put_val<uint64_t>(addr + l.unicode_length, s.size());
		const uint32_t state = (1u << 2) | (1u << 5) | (1u << 6);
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

TEST(CPythonExtensions, DebugOffsetsSelfDescribingHeaderFreeThreadedAndCStackShimSkip) {
	SparseMemory mem;
	constexpr uint64_t kRuntime = 0x100000;

	// Simulate a CPython 3.13t (free_threaded=1) runtime with custom offsets
	// (e.g. pyobject.size=32, custom interp_tstate_head=9120) via _Py_DebugOffsets.
	uint64_t dbg[71] = {};
	std::memcpy(&dbg[0], "xdebugpy", 8);
	dbg[1] = 0x030d05f0ULL;  // 3.13.5
	dbg[2] = 1;              // free_threaded
	dbg[5] = 664;            // runtime_state.interpreters_head
	dbg[9] = 9120;           // interpreter_state.threads_head
	dbg[21] = 8;             // thread_state.next
	dbg[23] = 80;            // thread_state.current_frame
	dbg[25] = 176;           // thread_state.native_thread_id
	dbg[29] = 8;             // interpreter_frame.previous
	dbg[30] = 0;             // interpreter_frame.executable
	dbg[33] = 70;            // interpreter_frame.owner
	dbg[35] = 128;           // code_object.filename
	dbg[36] = 136;           // code_object.name
	dbg[37] = 144;           // code_object.qualname
	dbg[44] = 32;            // pyobject.size (free-threaded 32B header)
	dbg[68] = 48;            // unicode_object.state
	dbg[69] = 32;            // unicode_object.length
	dbg[70] = 56;            // unicode_object.asciiobject_size
	mem.put(kRuntime, dbg, sizeof(dbg));

	auto layout = unwind::cpython::read_debug_offsets(mem, kRuntime);
	ASSERT_TRUE(layout.has_value());
	EXPECT_EQ(layout->version, (unwind::cpython::PythonVersion{3, 13}));
	EXPECT_TRUE(layout->free_threaded);
	EXPECT_TRUE(layout->from_debug_offsets);
	EXPECT_EQ(layout->interp_tstate_head, 9120u);
	EXPECT_EQ(layout->unicode_length, 32u);
	EXPECT_EQ(layout->unicode_ascii_data, 56u);

	// Chain: leaf_frame (owner=0) -> cstack_shim (owner=3, f_executable=Py_None) -> root_frame (owner=0).
	constexpr uint64_t kInterp = 0x200000;
	constexpr uint64_t kTState = 0x300000;
	constexpr uint64_t kFrameLeaf = 0x400000;
	constexpr uint64_t kFrameShim = 0x401000;
	constexpr uint64_t kFrameRoot = 0x402000;
	constexpr uint64_t kPyNone = 0x999000;  // deliberately unmapped / non-PyCodeObject
	constexpr uint64_t kCodeLeaf = 0x500000;
	constexpr uint64_t kCodeRoot = 0x501000;
	constexpr uint64_t kStrLeafFn = 0x600000;
	constexpr uint64_t kStrLeafFile = 0x601000;
	constexpr uint64_t kStrRootFn = 0x602000;
	constexpr uint64_t kStrRootFile = 0x603000;
	constexpr uint64_t kUtf8Buf = 0x604000;

	mem.put_val<uint64_t>(kRuntime + layout->runtime_interpreters_head, kInterp);
	mem.put_val<uint64_t>(kInterp + layout->interp_tstate_head, kTState);
	mem.put_val<uint64_t>(kTState + layout->tstate_native_tid, 4242);
	mem.put_val<uint64_t>(kTState + layout->tstate_next, 0);
	mem.put_val<uint64_t>(kTState + layout->tstate_frame_or_cframe, kFrameLeaf);

	mem.put_val<uint64_t>(kFrameLeaf + layout->frame_code, kCodeLeaf | 1ULL);
	mem.put_val<uint64_t>(kFrameLeaf + layout->frame_previous, kFrameShim);
	mem.put_val<uint8_t>(kFrameLeaf + layout->frame_owner, 0);

	mem.put_val<uint64_t>(kFrameShim + layout->frame_code, kPyNone);
	mem.put_val<uint64_t>(kFrameShim + layout->frame_previous, kFrameRoot);
	mem.put_val<uint8_t>(kFrameShim + layout->frame_owner, unwind::cpython::kFrameOwnedByCStack);

	mem.put_val<uint64_t>(kFrameRoot + layout->frame_code, kCodeRoot | 1ULL);
	mem.put_val<uint64_t>(kFrameRoot + layout->frame_previous, 0);
	mem.put_val<uint8_t>(kFrameRoot + layout->frame_owner, 0);

	mem.put_val<uint64_t>(kCodeLeaf + layout->code_name, kStrLeafFn);
	mem.put_val<uint64_t>(kCodeLeaf + layout->code_filename, kStrLeafFile);
	mem.put_val<uint64_t>(kCodeRoot + layout->code_name, kStrRootFn);
	mem.put_val<uint64_t>(kCodeRoot + layout->code_filename, kStrRootFile);

	mem.put_ascii(kStrLeafFn, *layout, "Attention.forward");
	// Put non-ASCII cached UTF-8 filename on leaf to test PyCompactUnicodeObject UTF-8 path.
	const std::string utf8_path = "/workspace/模型/attn.py";
	mem.put_val<uint64_t>(kStrLeafFile + layout->unicode_length, 19);
	mem.put_val<uint32_t>(kStrLeafFile + layout->unicode_state, (2u << 2) | (1u << 5));  // compact=1, ascii=0
	mem.put_val<uint64_t>(kStrLeafFile + layout->unicode_ascii_data, utf8_path.size());
	mem.put_val<uint64_t>(kStrLeafFile + layout->unicode_ascii_data + 8, kUtf8Buf);
	mem.put(kUtf8Buf, utf8_path.data(), utf8_path.size());

	mem.put_ascii(kStrRootFn, *layout, "train_loop");
	mem.put_ascii(kStrRootFile, *layout, "trainer.py");

	const auto frames = unwind::cpython::unwind_thread(mem, kRuntime, *layout, 4242);
	ASSERT_EQ(frames.size(), 2u);
	EXPECT_EQ(frames[0].function, "Attention.forward");
	EXPECT_EQ(frames[0].filename, utf8_path);
	EXPECT_EQ(frames[1].function, "train_loop");
	EXPECT_EQ(frames[1].filename, "trainer.py");

	// Corrupt cookie must be rejected cleanly.
	mem.put(kRuntime, "badcooki", 8);
	EXPECT_FALSE(unwind::cpython::read_debug_offsets(mem, kRuntime).has_value());
}

TEST(CPythonExtensions, TorchCompileDynamoInductorAndTritonFrameSplicing) {
	using unwind::cpython::Frame;
	using unwind::cpython::normalize_frame;

	const auto dynamo = normalize_frame(Frame{"torch_dynamo_resume_in_train_step_at_142", "train.py"});
	EXPECT_EQ(dynamo.function, "train_step [torch.compile:142]");
	EXPECT_EQ(dynamo.filename, "train.py");

	const auto fx = normalize_frame(Frame{"forward", "<eval_with_key>.17"});
	EXPECT_EQ(fx.function, "forward");
	EXPECT_EQ(fx.filename, "[torch.fx]");

	const auto inductor = normalize_frame(Frame{"call", "/tmp/torchinductor_root/ab/cxyz987.py"});
	EXPECT_EQ(inductor.function, "inductor_compiled_graph [torch.compile]");
	EXPECT_EQ(inductor.filename, "[torchinductor]/cxyz987.py");

	const auto triton = normalize_frame(Frame{"_attn_fwd", "/root/.triton/cache/4f8a1b/fused_attn.py"});
	EXPECT_EQ(triton.function, "_attn_fwd");
	EXPECT_EQ(triton.filename, "[triton]/fused_attn.py");

	// Verify symbolize::Processor splices [torch.fx] / [torchinductor] / [triton] Python frames
	// into vectorcall fallback when _PyEval_EvalFrameDefault is elided, and normalizes Triton
	// native launcher + Triton GPU kernel frames.
	struct AiStackResolver final : symbol::Resolver {
		symbol::Resolved kernel(uint64_t) override { return {"", ""}; }
		symbol::Resolved user(uint32_t, uint64_t addr) override {
			if (addr == 0x1001)
				return {"cuStreamSynchronize", "libcuda.so.1"};
			if (addr == 0x1002)
				return {"launch", "/root/.triton/cache/4f8a1b/cuda_utils.so"};
			if (addr == 0x1003)
				return {"_PyObject_VectorcallTstate", "/usr/lib/libpython3.13.so.1.0"};
			if (addr == 0x1004)
				return {"Py_BytesMain", "/usr/lib/libpython3.13.so.1.0"};
			return {"", ""};
		}
	};
	agent::symbolize::Processor proc(std::make_unique<AiStackResolver>(), nullptr);
	model::Batch batch;
	model::OffCPUSample sample;
	sample.task = {500, 500, "python3", "", {}};
	sample.stack = {
	        model::Frame{0, "triton_poi_fused_add_gelu_0", model::kGpuKernelModule, model::FrameKind::gpu_kernel},
	        model::Frame{0x1001, "", "", model::FrameKind::user},
	        model::Frame{0x1002, "", "", model::FrameKind::user},
	        model::Frame{0x1003, "", "", model::FrameKind::user},
	        model::Frame{0x1004, "", "", model::FrameKind::user},
	        // Trailing normalized Python frames (leaf-first) appended by wait_stack().
	        model::Frame{0, triton.function, triton.filename, model::FrameKind::user},
	        model::Frame{0, inductor.function, inductor.filename, model::FrameKind::user},
	        model::Frame{0, fx.function, fx.filename, model::FrameKind::user},
	        model::Frame{0, dynamo.function, "train.py", model::FrameKind::user},
	};
	batch.offcpu.push_back(std::move(sample));
	proc.process(batch);

	const auto& st = batch.offcpu[0].stack;
	ASSERT_EQ(st.size(), 9u);
	EXPECT_EQ(st[0].module, model::kGpuKernelModule);
	EXPECT_EQ(st[0].function, "triton_poi_fused_add_gelu_0 [triton]");
	EXPECT_EQ(st[1].function, "cuStreamSynchronize");
	EXPECT_EQ(st[2].module, "[triton]");
	EXPECT_EQ(st[2].function, "launch");
	// Python frames spliced right at _PyObject_VectorcallTstate (index 3..6), before native outer frames (7..8).
	EXPECT_EQ(st[3].module, "[triton]/fused_attn.py");
	EXPECT_EQ(st[4].module, "[torchinductor]/cxyz987.py");
	EXPECT_EQ(st[5].module, "[torch.fx]");
	EXPECT_EQ(st[6].function, "train_step [torch.compile:142]");
	EXPECT_EQ(st[7].function, "_PyObject_VectorcallTstate");
	EXPECT_EQ(st[8].function, "Py_BytesMain");
}

TEST(CPythonExtensions, LiveProcessLocateRuntimeAndUnwindViaDebugOffsets) {
	if (!std::filesystem::exists("/usr/bin/python3")) {
		GTEST_SKIP() << "/usr/bin/python3 not present";
	}
	int pipefd[2] = {-1, -1};
	ASSERT_EQ(::pipe(pipefd), 0);

	const char* script = R"(
import os, sys, threading, time

ready_fd = int(sys.argv[1])

def torch_dynamo_resume_in_train_step_at_88():
    os.write(ready_fd, f"{threading.get_native_id()}\n".encode())
    os.close(ready_fd)
    time.sleep(30)

code = compile("def forward(fn):\n    return fn()\n", "<eval_with_key>.5", "exec")
ns = {}
exec(code, ns)

def worker_entry():
    ns["forward"](torch_dynamo_resume_in_train_step_at_88)

t = threading.Thread(target=worker_entry, daemon=True)
t.start()
t.join()
)";

	const pid_t child = ::fork();
	ASSERT_GE(child, 0);
	if (child == 0) {
		::close(pipefd[0]);
		std::string fd_arg = std::to_string(pipefd[1]);
		::execl("/usr/bin/python3", "python3", "-c", script, fd_arg.c_str(), nullptr);
		::_exit(127);
	}
	::close(pipefd[1]);

	struct ChildGuard {
		pid_t pid;
		int rfd;
		~ChildGuard() {
			if (rfd >= 0)
				::close(rfd);
			if (pid > 0) {
				::kill(pid, SIGKILL);
				int status = 0;
				(void)::waitpid(pid, &status, 0);
			}
		}
	} guard{child, pipefd[0]};

	char buf[64] = {};
	ssize_t n = ::read(pipefd[0], buf, sizeof(buf) - 1);
	ASSERT_GT(n, 0);
	const auto worker_tid = static_cast<uint32_t>(std::stoul(std::string(buf, static_cast<size_t>(n))));
	ASSERT_GT(worker_tid, 0u);

	auto runtime = unwind::cpython::locate_runtime("/proc", static_cast<uint32_t>(child));
	ASSERT_TRUE(runtime.has_value()) << "failed to locate _PyRuntime in live python3 child";
	if (runtime->layout.version.minor >= 13) {
		EXPECT_TRUE(runtime->layout.from_debug_offsets);
	}

	unwind::cpython::ProcessMemoryReader mem(static_cast<uint32_t>(child));
	const auto tstates = unwind::cpython::enumerate_thread_states(mem, runtime->runtime_addr, runtime->layout);
	EXPECT_GE(tstates.size(), 2u);
	EXPECT_TRUE(std::ranges::any_of(tstates, [&](const auto& p) { return p.first == worker_tid; }));

	const auto raw_frames = unwind::cpython::unwind_thread(mem, runtime->runtime_addr, runtime->layout, worker_tid);
	ASSERT_GE(raw_frames.size(), 3u);

	std::vector<unwind::cpython::Frame> frames;
	for (const auto& rf : raw_frames) {
		frames.push_back(unwind::cpython::normalize_frame(rf));
	}
	EXPECT_TRUE(std::ranges::any_of(frames, [](const auto& f) {
		return f.function.find("train_step [torch.compile:88]") != std::string::npos;
	}));
	EXPECT_TRUE(std::ranges::any_of(frames, [](const auto& f) {
		return f.filename == "[torch.fx]" && f.function.find("forward") != std::string::npos;
	}));
	EXPECT_TRUE(std::ranges::any_of(
	        frames, [](const auto& f) { return f.function.find("worker_entry") != std::string::npos; }));
}

}  // namespace
}  // namespace etrace
