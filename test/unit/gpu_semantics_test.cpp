#include <gtest/gtest.h>
#include <algorithm>
#include <chrono>
#include <future>
#include <thread>
#include <vector>
#include "agent/source/gpu/cuda_semantics.h"

namespace etrace::agent::gpu {
namespace {
class Capture final : public causality::IEventSink {
public:
	std::vector<causality::v1::Event> events;
	causality::Status emit(causality::v1::Event event) override {
		events.push_back(std::move(event));
		return {};
	}
	causality::Status flush(std::stop_token) override { return {}; }
};

TEST(GpuSemantics, SequencesScopeContextOwnerGenerationAndSession) {
	CudaSemanticsSource source(true);
	Capture sink;
	ASSERT_TRUE(source.start({.host_id = "h", .job_id = "j"}, sink).ok());
	StreamKey first{1, 0, 1, 2, StreamKind::ptds};
	auto next = first;
	next.thread_tid = 3;
	ASSERT_TRUE(source.record_launch(first, 1, 100, 110).ok());
	ASSERT_TRUE(source.record_launch(next, 2, 120, 150).ok());
	ASSERT_TRUE(source.record_launch(first, 3, 151, 160, 42).ok());
	ASSERT_EQ(sink.events.size(), 3u);
	EXPECT_EQ(sink.events[0].activity().stream_sequence(), 1u);
	EXPECT_EQ(sink.events[1].activity().stream_sequence(), 1u);
	EXPECT_EQ(sink.events[2].activity().stream_sequence(), 2u);
	EXPECT_FALSE(sink.events[0].activity().has_launch_instance());
	EXPECT_EQ(sink.events[2].activity().launch_instance(), 42u);
	EXPECT_FALSE(source.record_launch(first, 4, 160, 150).ok());
	source.stop();
	ASSERT_TRUE(source.start({.host_id = "h", .job_id = "j"}, sink).ok());
	ASSERT_TRUE(source.record_launch(first, 1, 200, 210).ok());
	EXPECT_EQ(sink.events.back().activity().stream_sequence(), 1u);
	EXPECT_NE(sink.events.front().id().source_instance(), sink.events.back().id().source_instance());
}

TEST(GpuSemantics, EventWaitBindsAtEntryAndDoesNotCrossContexts) {
	CudaSemanticsSource source(true);
	Capture sink;
	ASSERT_TRUE(source.start({.host_id = "h", .job_id = "j"}, sink).ok());
	StreamKey stream{1, 33}, other{2, 33};
	auto first = source.record_event(stream, 9, 100);
	auto second = source.record_event(stream, 9, 120);
	EXPECT_EQ(first.record_generation, 1u);
	EXPECT_EQ(second.record_generation, 2u);
	ASSERT_TRUE(source.record_event_synchronize(22, 23, 9, 110, 130, 1).ok());
	auto& prerequisite = sink.events.back().wait().prerequisites(0);
	EXPECT_EQ(prerequisite.generation(), first.record_generation);
	ASSERT_TRUE(source.record_event_synchronize(22, 23, 9, 110, 130).ok());
	EXPECT_EQ(sink.events.back().wait().mode(), causality::v1::OPAQUE);
	EXPECT_TRUE(sink.events.back().wait().prerequisites().empty());
	ASSERT_TRUE(source.record_stream_wait_event(other, 9, 140).ok());
	EXPECT_TRUE(sink.events.back().resources(0).partial());
	ASSERT_TRUE(source.record_stream_wait_event(stream, 9, 141).ok());
	EXPECT_EQ(sink.events.back().resources(0).generation(), 2u);
}

TEST(GpuSemantics, StreamReuseDoesNotRetainBlockingBarrier) {
	CudaSemanticsSource source(true);
	Capture sink;
	ASSERT_TRUE(source.start({.host_id = "h", .job_id = "j"}, sink).ok());
	ASSERT_TRUE(source.record_launch(StreamKey{1, 8}, 1, 10, 20).ok());
	ASSERT_TRUE(source.record_launch(StreamKey{2, 8}, 2, 21, 24).ok());
	ASSERT_TRUE(source.record_launch(StreamKey{1, 8, 2, 0, StreamKind::non_blocking}, 3, 25, 26).ok());
	EXPECT_TRUE(source.legacy_barrier_targets(1).empty());
	EXPECT_EQ(source.legacy_barrier_targets(2), std::vector<uint64_t>{8});
}

TEST(GpuSemantics, CompletionAndGateAttachTheirOwnStreamPrefixes) {
	CudaSemanticsSource source(true);
	Capture sink;
	ASSERT_TRUE(source.start({.host_id = "h", .job_id = "j"}, sink).ok());
	StreamKey first{1, 8}, second{1, 9};
	ASSERT_TRUE(source.record_launch(first, 1, 10, 20).ok());
	ASSERT_TRUE(source.record_launch(first, 2, 30, 40).ok());
	ASSERT_TRUE(source.record_launch(second, 3, 10, 30).ok());
	ASSERT_TRUE(source.record_event(first, 9, 15, 41).status.ok());
	ASSERT_TRUE(source.record_stream_wait_event(second, 9, 31).ok());
	EXPECT_EQ(sink.events.at(3).synchronization().stream_prefix(), 2u);
	EXPECT_EQ(sink.events.at(4).synchronization().stream_prefix(), 1u);
}

TEST(GpuSemantics, DestroyedBlockingStreamIsNotVisibleUntilNewGeneration) {
	CudaSemanticsSource source(true);
	Capture sink;
	ASSERT_TRUE(source.start({.host_id = "h", .job_id = "j"}, sink).ok());
	StreamKey first{1, 8};
	ASSERT_TRUE(source.record_launch(first, 1, 10, 20).ok());
	ASSERT_TRUE(source.destroy_stream(first, 25).ok());
	EXPECT_TRUE(source.legacy_barrier_targets(1).empty());
	EXPECT_FALSE(source.record_launch(first, 2, 30, 40).ok());
	++first.generation;
	ASSERT_TRUE(source.record_launch(first, 3, 50, 60).ok());
	EXPECT_EQ(sink.events.back().activity().stream_sequence(), 1u);
	EXPECT_EQ(sink.events.at(1).lifecycle().action(), causality::v1::ResourceLifecycle::DESTROY);
}

TEST(GpuSemantics, ShutdownQuiescesSinkBeforeReturning) {
	using namespace std::chrono_literals;
	struct Block final : public causality::IEventSink {
		std::promise<void> entered, release;
		causality::Status emit(causality::v1::Event) override {
			entered.set_value();
			if (release.get_future().wait_for(2s) != std::future_status::ready)
				return causality::Status::Unavailable("timeout");
			return {};
		}
		causality::Status flush(std::stop_token) override { return {}; }
	} sink;
	CudaSemanticsSource source(true);
	ASSERT_TRUE(source.start({.host_id = "h", .job_id = "j"}, sink).ok());
	auto event = std::async(std::launch::async, [&] { return source.record_launch({1, 8}, 1, 10, 20); });
	ASSERT_EQ(sink.entered.get_future().wait_for(2s), std::future_status::ready);
	auto stop = std::async(std::launch::async, [&] { source.stop(); });
	EXPECT_EQ(stop.wait_for(10ms), std::future_status::timeout);
	sink.release.set_value();
	EXPECT_TRUE(event.get().ok());
	stop.get();
	EXPECT_FALSE(source.record_launch({1, 8}, 2, 30, 40).ok());
}

TEST(GpuSemantics, ContextAndEventLifetimesAreDisjoint) {
	CudaSemanticsSource source(true);
	Capture sink;
	ASSERT_TRUE(source.start({.host_id = "h", .job_id = "j"}, sink).ok());
	StreamKey a{1, 33}, b{1, 33};
	a.context_generation = 1;
	b.context_generation = 2;
	ASSERT_TRUE(source.record_event(a, 9, 100).status.ok());
	const auto original = sink.events.back().resources(0);
	ASSERT_TRUE(source.destroy_event(a, 9, 102).ok());
	ASSERT_TRUE(source.record_stream_wait_event(a, 9, 105).ok());
	EXPECT_TRUE(sink.events.back().resources(0).partial());
	ASSERT_TRUE(source.record_event(a, 9, 110).status.ok());
	EXPECT_NE(original.opaque_id(), sink.events.back().resources(0).opaque_id());
	ASSERT_TRUE(source.destroy_context(a, 120).ok());
	ASSERT_TRUE(source.record_stream_wait_event(b, 9, 140).ok());
	EXPECT_TRUE(sink.events.back().resources(0).partial());
	EXPECT_FALSE(source.record_event(a, 9, 145).status.ok());
	ASSERT_TRUE(source.record_launch(b, 11, 150, 160).ok());
	EXPECT_EQ(sink.events.back().activity().stream_sequence(), 1u);
}

TEST(GpuSemantics, PtdsOwnerReuseAndExpiredEventHistory) {
	CudaSemanticsSource source(true);
	Capture sink;
	ASSERT_TRUE(source.start({.host_id = "h", .job_id = "j"}, sink).ok());
	StreamKey ptds{1, 0, 1, 2, StreamKind::ptds};
	ptds.thread_start_ns = 1;
	ASSERT_TRUE(source.record_launch(ptds, 1, 10, 11).ok());
	const auto first = sink.events.back().actor();
	ptds.thread_start_ns = 2;
	ASSERT_TRUE(source.record_launch(ptds, 2, 13, 14).ok());
	EXPECT_NE(first.opaque_id(), sink.events.back().actor().opaque_id());
	EXPECT_EQ(sink.events.back().activity().stream_sequence(), 1u);
	for (uint64_t t = 20; t <= 60; ++t)
		ASSERT_TRUE(source.record_event(ptds, 5, t).status.ok());
	ASSERT_TRUE(source.record_stream_wait_event(ptds, 5, 21).ok());
	EXPECT_TRUE(sink.events.back().resources(0).partial());
	EXPECT_TRUE(std::ranges::any_of(sink.events, [](const auto& ev) {
		return ev.has_gap() && ev.gap().reason() == "cuda_event_history_exhausted";
	}));
}
}  // namespace
}  // namespace etrace::agent::gpu
