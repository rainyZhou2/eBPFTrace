// SPDX-License-Identifier: Apache-2.0
#include <gtest/gtest.h>

#include <chrono>
#include <future>
#include <latch>
#include <string_view>

#include "graph_worker/read_coalescer.h"
#include "platform/error.h"

namespace etrace::causality {
namespace {
using namespace std::chrono_literals;

v1::WindowInput snapshot(std::string_view job) {
	v1::WindowInput result;
	result.set_job_id(std::string(job));
	return result;
}

TEST(InflightWindowCoalescer, CancelledRunningReadStillConsumesCapacityUntilLoaderExits) {
	InflightWindowCoalescer coalescer(128, 1);
	WindowCacheKey key;
	key.immutable_snapshot = true;
	std::stop_source source;
	std::latch entered(1);
	std::latch release(1);
	auto reader = std::async(std::launch::async, [&] {
		return coalescer.load(key, source.get_token(), [&](std::stop_token token) {
			entered.count_down();
			release.wait();
			EXPECT_TRUE(token.stop_requested());
			return snapshot("abandoned");
		});
	});
	entered.wait();
	source.request_stop();
	EXPECT_THROW(reader.get(), Error);
	auto second = std::async(std::launch::async, [&] {
		return coalescer.load(key, {}, [](std::stop_token) { return snapshot("unplanned"); });
	});
	EXPECT_EQ(second.wait_for(500ms), std::future_status::ready);
	release.count_down();
	EXPECT_THROW(second.get(), Error);
	const auto deadline = std::chrono::steady_clock::now() + 2s;
	while (std::chrono::steady_clock::now() < deadline) {
		try {
			auto value = coalescer.load(key, {}, [](std::stop_token) { return snapshot("recovered"); });
			EXPECT_EQ(value->job_id(), "recovered");
			return;
		} catch (const Error& e) {
			ASSERT_STREQ(e.what(), "window read capacity exhausted");
			std::this_thread::sleep_for(1ms);
		}
	}
	FAIL() << "capacity not restored";
}

TEST(InflightWindowCoalescer, ClearDoesNotLetAnOlderReadRepopulateTheCache) {
	InflightWindowCoalescer coalescer(128, 2);
	WindowCacheKey key;
	key.immutable_snapshot = true;
	std::latch entered(1);
	std::latch release(1);
	auto reader = std::async(std::launch::async, [&] {
		return coalescer.load(key, {}, [&](std::stop_token) {
			entered.count_down();
			release.wait();
			return snapshot("old");
		});
	});
	entered.wait();
	coalescer.clear();
	auto fresh = std::async(std::launch::async, [&] {
		return coalescer.load(key, {}, [](std::stop_token) { return snapshot("new"); });
	});
	EXPECT_EQ(fresh.wait_for(500ms), std::future_status::ready);
	release.count_down();
	EXPECT_EQ(reader.get()->job_id(), "old");
	EXPECT_EQ(fresh.get()->job_id(), "new");
	auto cached = coalescer.load(key, {}, [](std::stop_token) { return snapshot("unexpected"); });
	EXPECT_EQ(cached->job_id(), "new");
}

TEST(InflightWindowCoalescer, EmptyValuesCannotBypassCacheCapacityAndFailedReadsCanBeRetried) {
	InflightWindowCoalescer coalescer(16, 1);
	WindowCacheKey key;
	key.immutable_snapshot = true;
	EXPECT_THROW(coalescer.load(key, {}, [](std::stop_token) -> v1::WindowInput { throw Error("offline"); }),
	             Error);
	EXPECT_EQ(coalescer.load(key, {}, [](std::stop_token) { return v1::WindowInput{}; })->ByteSizeLong(), 0U);
	auto fresh = coalescer.load(key, {}, [](std::stop_token) { return snapshot("fresh"); });
	EXPECT_EQ(fresh->job_id(), "fresh");
}
}  // namespace
}  // namespace etrace::causality
