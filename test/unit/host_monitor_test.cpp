#include <gtest/gtest.h>

#include "agent/policy/host_monitor.h"
#include "capture/local_config.h"

namespace etrace::agent::policy {
namespace {

TEST(HostMonitor, AccountsForAttemptsAndMaximumWriteRate) {
	const auto now = ProcessCounters::Clock::now();
	ProcessCounters start{now, 1, 4096, 128, 1024, 42, 0};
	ProcessCounters end{now + 2s, 1.25, 8192, 384, 1100, 45, 103};
	const auto measured = rates(start, end);
	EXPECT_EQ(measured.write_bytes_per_second, 128u);
	EXPECT_EQ(measured.export_bytes_per_second, 52u);
	EXPECT_EQ(measured.events_per_second, 2u);
	EXPECT_EQ(measured.cpu_millis, 125u);
	EXPECT_EQ(measured.rss_bytes, 8192u);
	EXPECT_THROW(rates(end, start), Error);
	end.events = 1;
	EXPECT_THROW(rates(start, end), Error);
	Traffic traffic;
	traffic.exported = 42;
	auto live = process_counters(traffic);
	EXPECT_EQ(live.exported, 42u);
	EXPECT_GT(live.rss_bytes, 0u);
}

TEST(HostMonitor, WithdrawsOnHardMemoryEvenWhenAnotherResourceIsHotter) {
	const auto now = ProcessCounters::Clock::now();
	HostPressure pressure;
	HostUsage exceeded;
	exceeded.limited = true;
	EXPECT_EQ(pressure.update(now, exceeded), HostAction::reduce);
	EXPECT_EQ(pressure.update(now + 1s, {}), HostAction::reduce);
	EXPECT_EQ(pressure.update(now + 11s, {}), HostAction::normal);
	EXPECT_EQ(pressure.update(now + 12s, exceeded), HostAction::reduce);
	EXPECT_EQ(pressure.update(now + 22s, exceeded), HostAction::withdraw);
	EXPECT_EQ(pressure.update(now + 100s, {}), HostAction::withdraw);
	exceeded.memory_exceeded = true;
	EXPECT_EQ(HostPressure{}.update(now, exceeded), HostAction::withdraw);
}

TEST(HostMonitor, SplitsStandaloneAllowanceBeforeStartingEitherSource) {
	const std::string raw = R"(directory: /run/etrace/budget
capacity: {events_per_second: 20000, export_bytes_per_second: 1, rss_bytes: 536870912, map_bytes: 268435456, cpu_millis: 200, bpf_cpu_millis: 80, write_bytes_per_second: 2097152}
)";
	EXPECT_THROW(capture::standalone_budget(raw), Error);
	const auto config = capture::standalone_budget(raw + "base: " + raw.substr(raw.find('{')));
	offcpu::Options profile;
	FactOptions facts;
	facts.linux_events = true;
	capture::constrain_profile(config, 1s, profile, &facts);
	EXPECT_EQ(profile.map_budget + facts.max_map_bytes, config.base.map_bytes);
	EXPECT_LE(profile.trace_rate + profile.stack_rate + facts.events_per_second, config.base.events_per_second);
	EXPECT_EQ(profile.state_store, offcpu::kStateHash);
	EXPECT_TRUE(profile.policy.enabled);
	EXPECT_THROW(capture::standalone_budget(raw + raw), Error);
}

}  // namespace
}  // namespace etrace::agent::policy
