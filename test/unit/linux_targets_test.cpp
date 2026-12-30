#include <gtest/gtest.h>

#include <future>
#include <stdexcept>
#include <thread>

#include "agent/source/linux/targets.h"

namespace etrace::agent::linux_source {
namespace {

linux_record record_for(const TargetInbox& inbox) {
	linux_record record{};
	record.tgid = inbox.pid;
	record.tid = inbox.pid;
	record.revision = (uint64_t{inbox.generation} << 32) | 1;
	record.kind = LS_WAKING;
	return record;
}

TEST(LinuxTargets, ReusedPidCannotReceiveRetiredOrMisroutedRecords) {
	TargetTable table;
	EXPECT_THROW(table.prepare(0), std::runtime_error);
	EXPECT_THROW(table.prepare(UINT32_MAX), std::runtime_error);
	auto original = table.prepare(100);
	table.publish(original);
	EXPECT_THROW(table.prepare(100), std::runtime_error);
	auto other = table.prepare(101);
	table.publish(other);
	auto old = record_for(*original);
	table.route(old);
	table.withdraw(*original);
	auto replacement = table.prepare(original->pid);
	table.publish(replacement);
	ASSERT_NE(original->generation, replacement->generation);
	table.withdraw(*original);
	table.route(old);
	auto foreign = record_for(*replacement);
	foreign.tgid = other->pid;
	table.route(foreign);
	auto current = record_for(*replacement);
	current.object = (uint64_t{other->pid} << 32) | 104;
	current.peer_start = 500;
	current.peer_priority = 120;
	table.route(current);
	auto own = record_for(*other);
	own.object = (uint64_t{other->pid} << 32) | 105;
	table.route(own);

	std::vector<linux_record> received;
	ASSERT_EQ(original->drain({}, received), 1U);
	EXPECT_EQ(received.back().revision, old.revision);
	ASSERT_EQ(replacement->drain({}, received), 1U);
	EXPECT_EQ(received.back().revision, current.revision);
	EXPECT_EQ(received.back().object, 0U);
	EXPECT_EQ(received.back().peer_start, 0U);
	EXPECT_EQ(received.back().peer_priority, 0U);
	ASSERT_EQ(other->drain({}, received), 1U);
	EXPECT_EQ(received.back().object, own.object);
}

TEST(LinuxTargets, FullTableAndNoisyRankAreBoundedIndependently) {
	TargetTable table;
	auto noisy = table.prepare(1);
	table.publish(noisy);
	auto quiet = table.prepare(2);
	table.publish(quiet);
	for (uint32_t pid = 3; pid <= LS_MAX_TARGETS; ++pid)
		table.publish(table.prepare(pid));
	EXPECT_THROW(table.prepare(LS_MAX_TARGETS + 1), std::runtime_error);
	for (size_t i = 0; i < TargetInbox::capacity + 10; ++i)
		table.route(record_for(*noisy));
	table.route(record_for(*quiet));
	EXPECT_EQ(noisy->lost(), 10U);
	EXPECT_EQ(noisy->lost(), 0U);
	EXPECT_EQ(quiet->lost(), 0U);
	std::vector<linux_record> received;
	EXPECT_EQ(noisy->drain({}, received), TargetInbox::capacity);
	EXPECT_EQ(quiet->drain({}, received), 1U);
	table.withdraw(*noisy);
	EXPECT_NO_THROW(table.publish(table.prepare(LS_MAX_TARGETS + 1)));
}

TEST(LinuxTargets, OldReaderCannotCrossRebindDuringConcurrentDelivery) {
	TargetTable table;
	auto target = table.prepare(42);
	auto stale = record_for(*target);
	table.publish(target);
	std::promise<void> started;
	std::jthread reader([&](std::stop_token stop) {
		for (unsigned i = 0; i < 100000 && !stop.stop_requested(); ++i) {
			table.route(stale);
			if (i == 0)
				started.set_value();
		}
	});
	ASSERT_EQ(started.get_future().wait_for(std::chrono::seconds{1}), std::future_status::ready);
	for (int i = 0; i < 64; ++i) {
		table.withdraw(*target);
		target = table.prepare(42);
		table.publish(target);
		table.route(record_for(*target));
		std::vector<linux_record> seen;
		ASSERT_EQ(target->drain({}, seen), 1U);
		EXPECT_EQ(seen.front().revision >> 32, target->generation);
	}
}

}  // namespace
}  // namespace etrace::agent::linux_source
