#include <gtest/gtest.h>
#include <linux/futex.h>

#include <algorithm>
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
	agent::linux_source::Decoder dec({.host_id = "h1", .job_id = "j1", .max_events_per_second = 10000}, sink);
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
	agent::linux_source::Decoder dec({.host_id = "h1", .job_id = "j1", .max_events_per_second = 20000}, sink);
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

}  // namespace
}  // namespace etrace
