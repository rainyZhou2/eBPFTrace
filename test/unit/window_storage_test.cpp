#include <gtest/gtest.h>
#include <algorithm>
#include <atomic>
#include <cstdlib>
#include <filesystem>
#include <map>
#include <thread>

#include <nlohmann/json.hpp>
#include "causality/engine.h"
#include "causality/manifest.h"
#include "causality/solver_policy.h"
#include "graph_worker/shard_work.h"
#include "model/offcpu_evidence.h"
#include "platform/digest.h"
#include "query/diagnosis.h"
#include "query/http.h"
#include "query/impact.h"
#include "query/original_wait.h"
#include "simulation_fixture.h"
#include "storage/clickhouse/clickhouse.h"
#include "storage/clickhouse/routing.h"

namespace etrace {
namespace {
namespace v1 = causality::v1;
class WindowStorage : public ::testing::Test {
protected:
	storage::clickhouse::Options settings;
	std::string db;
	std::unique_ptr<storage::clickhouse::Store> store;
	const int64_t epoch = unix_nano(now()) - 100000000;
	causality::Job job;
	v1::FactBatch batch;
	v1::Event make(std::string source, uint64_t seq, int64_t delta = 10) {
		v1::Event e;
		e.mutable_id()->set_source_instance(source);
		e.mutable_id()->set_sequence(seq);
		e.set_schema_version(1);
		e.set_job_id("bounded");
		e.set_host_id("node");
		e.set_provider("timer");
		auto& t = *e.mutable_stamp();
		t.set_domain("monotonic");
		t.set_calibration_epoch(1);
		t.set_raw_ns(1000 + delta);
		t.set_normalized_ns(epoch + delta);
		t.set_uncertainty_ns(0);
		e.mutable_execution()->set_kind(v1::RESOURCE_SERVICE);
		e.mutable_execution()->set_predecessors_complete(true);
		*e.mutable_execution()->mutable_end() = t;
		e.mutable_execution()->mutable_end()->set_raw_ns(1005 + delta);
		e.mutable_execution()->mutable_end()->set_normalized_ns(epoch + delta + 5);
		return e;
	}
	void SetUp() override {
		const auto* address = std::getenv("ETRACE_CLICKHOUSE_ADDR");
		if (!address)
			GTEST_SKIP() << "no isolated database";
		storage::clickhouse::Options o;
		o.addrs = {address};
		if (auto s = std::getenv("ETRACE_CLICKHOUSE_USER"))
			o.username = s;
		if (auto s = std::getenv("ETRACE_CLICKHOUSE_PASSWORD"))
			o.password = s;
		db = "etrace_win_" + std::to_string(unix_nano(now()));
		o.database = db;
		if (std::getenv("ETRACE_TEST_DISTRIBUTED_ROUTES"))
			o.cluster = "diagnostics";
		o.max_open_conns = 1;
		o.causality_enabled = true;
		settings = o;
		store = std::make_unique<storage::clickhouse::Store>(o);
		job.id = std::string(64, 'a');
		job.revision = 1;
		job.input_cutoff = epoch + 3600000000000LL;
		job.request.set_job_id("bounded");
		job.request.set_begin_ns(epoch);
		job.request.set_end_ns(epoch + 10000000);
		*job.request.mutable_target() = make("zz", 1).id();
		batch.set_batch_id("b");
	}
	v1::Event service(std::string source, uint64_t seq, int64_t at) {
		auto event = make(std::move(source), seq, at);
		auto& fence = *event.add_resources();
		fence.set_kind("execution_fence");
		fence.set_scope("node");
		fence.set_generation(1);
		fence.set_opaque_id("serial");
		return event;
	}
	static void after(v1::Event& event, const std::string& source, uint64_t sequence) {
		auto& link = *event.add_dependencies();
		link.set_relation(v1::EXECUTION_ORDER);
		*link.mutable_resource() = event.resources(0);
		link.mutable_prerequisite()->set_source_instance(source);
		link.mutable_prerequisite()->set_sequence(sequence);
	}
	void flush(size_t id) {
		batch.set_batch_id(std::to_string(id));
		store->write_facts("t", batch);
		batch.clear_events();
	}
	void chain(size_t count) {
		for (size_t i = 1; i <= count; ++i) {
			auto& e = *batch.add_events();
			e = service("owner", i, i * 10);
			if (i > 1)
				after(e, "owner", i - 1);
			if (i % 1024 == 0 || i == count)
				flush(i);
		}
		*job.request.mutable_target() = make("owner", count).id();
		job.input_cutoff = unix_nano(now());
	}
	void fan_in(size_t depth, size_t lanes, bool missing) {
		constexpr size_t width = 32;
		ASSERT_EQ(lanes % width, 0u);
		size_t written = 0;
		auto target = service("reduce", 1, (depth + 2) * 10);
		for (size_t group = 0; group < lanes / width; ++group) {
			auto join = service("join-" + std::to_string(group), 1, (depth + 1) * 10);
			for (size_t i = 0; i < width; ++i) {
				const auto lane = group * width + i;
				const auto source = "lane-" + std::to_string(lane);
				for (size_t seq = 1; seq <= depth; ++seq) {
					if (missing && lane == 0 && seq == depth)
						continue;
					auto& e = *batch.add_events();
					e = service(source, seq, seq * 10);
					if (seq > 1)
						after(e, source, seq - 1);
					if (batch.events_size() == 1024)
						flush(++written);
				}
				after(join, source, depth);
			}
			after(target, join.id().source_instance(), 1);
			*batch.add_events() = std::move(join);
			if (batch.events_size() == 1024)
				flush(++written);
		}
		*job.request.mutable_target() = target.id();
		*batch.add_events() = std::move(target);
		flush(++written);
		job.input_cutoff = unix_nano(now());
	}
	void publish_pair(uint64_t last) {
		store->submit("t", job.id, job.request);
		*batch.add_events() = make("zz", 1);
		*batch.add_events() = make("zz", last, 40);
		flush(1);
		auto pending = store->pending("t", 4);
		ASSERT_EQ(pending.size(), 1u);
		job = pending.front();
		auto input = store->load("t", job, 10, 8192);
		causality::pin_solver_policy(input, {});
		input.clear_revision();
		causality::seal_snapshot(input, job.input_cutoff);
		auto data = input.SerializeAsString();
		auto hash = sha256_hex(data);
		input.set_revision(job.revision);
		auto result = causality::solve(input);
		*result.mutable_manifest() = input.manifest();
		result.set_snapshot_ref(hash);
		store->save_artifact("t", job.id, job.revision, job.input_cutoff, causality::ArtifactKind::input,
		                     {hash, data});
		store->publish("t", job, result, hash);
		ASSERT_TRUE(store->pending("t", 4).empty());
	}
	void TearDown() override {
		if (store)
			store->execute("DROP DATABASE IF EXISTS " + storage::clickhouse::quote_ident(db) +
			               (settings.cluster.empty() ? "" : " ON CLUSTER diagnostics"));
	}
};

TEST_F(WindowStorage, MetersWindowSlicesAndInventoryUsingServerReadProgress) {
	*batch.add_events() = make("zz", 1);
	store->write_facts("t", batch);
	job.window_reads = std::make_shared<causality::WindowReadUsage>();
	auto slice = job;
	ASSERT_EQ(store->load("t", slice, 16, 1 << 20).events_size(), 1);
	const auto bytes = job.window_reads->bytes;
	const auto queries = job.window_reads->queries;
	EXPECT_GT(queries, 0u);
	EXPECT_GT(bytes, 0u);
	const auto inventory = store->inventory("t", job, 2, 128);
	ASSERT_EQ(inventory.partitions.size(), 2u);
	EXPECT_EQ(job.window_reads->queries, queries + 2);
	EXPECT_GT(job.window_reads->bytes, bytes);
	EXPECT_FALSE(job.window_reads->saturated);
	job.window_reads->bytes = UINT64_MAX;
	EXPECT_EQ(store->load("t", job, 16, 1 << 20).events_size(), 1);
	EXPECT_EQ(job.window_reads->bytes, UINT64_MAX);
	EXPECT_TRUE(job.window_reads->saturated);
}

TEST_F(WindowStorage, LargeWindowPinsInputsAndReusesUnchangedLeaves) {
	using namespace causality;
	for (int i = 0; i < 64; ++i) {
		batch.clear_events();
		batch.set_batch_id(std::to_string(i));
		for (int j = 1; j <= 1024; ++j)
			*batch.add_events() = make("stream-" + std::to_string(i), j, j * 10);
		store->write_facts("t", batch);
	}
	batch.clear_events();
	batch.set_batch_id("target");
	*batch.add_events() = make("zz", 1, 30);
	store->write_facts("t", batch);
	job.input_cutoff = unix_nano(now());
	LocalLeaseCoordinator lease;
	WorkerOptions opts;
	opts.partition = {8, 35000, "c", 1, true, true};
	opts.stage_results = true;
	auto logger = log::Logger::discard();
	ShardWork work(*store, lease, "t", job, opts, logger);
	ShardReceipt receipt;
	auto input = work.large_window({}, {}, receipt);
	ASSERT_TRUE(input);
	ASSERT_FALSE(input->truncated());
	ASSERT_EQ(input->events_size(), 1);
	ASSERT_GE(receipt.results.size(), 8u);
	EXPECT_EQ(solve(*input).critical_path().duration().lower_ns(), 5u);
	auto pinned = work.discover();
	ASSERT_EQ(pinned.revision, 1u);
	batch.clear_events();
	batch.set_batch_id("conflicting-version");
	*batch.add_events() = make("zz", 1, 40);
	store->write_facts("t", batch);
	ShardReceipt same;
	ASSERT_EQ(work.large_window({}, pinned, same)->SerializeAsString(), input->SerializeAsString());
	EXPECT_EQ(same.results, receipt.results);
	job.previous_snapshot_cutoff = job.input_cutoff;
	job.input_cutoff = unix_nano(now());
	job.revision++;
	ShardWork updated(*store, lease, "t", job, opts, logger);
	ShardReceipt revised;
	auto next = updated.large_window({}, {}, revised);
	ASSERT_TRUE(next);
	EXPECT_EQ(next->events_size(), 2);
	EXPECT_NE(solve(*next).status(), "COMPLETE");
	EXPECT_EQ(revised.reused + 1, receipt.results.size());
	EXPECT_NE(revised.plan, receipt.plan);
	size_t scheduled = 0;
	for (size_t i = 0; i < revised.results.size(); ++i) {
		auto p = lease.lookup("shard/" + revised.plan + "/" + std::to_string(i));
		if (p.revision)
			++scheduled;
		if (receipt.results[i] == revised.results[i]) {
			EXPECT_FALSE(p.revision);
		}
	}
	EXPECT_EQ(scheduled, 1u);
}

TEST_F(WindowStorage, DistributedChainRetainsEveryServiceAndFailsClosedOnMissingLeaf) {
	using namespace causality;
	constexpr size_t count = 65536;
	chain(count);
	WorkerOptions opts;
	opts.partition = {8, 35000, "c", 1, true, true};
	opts.stage_results = true;
	LocalLeaseCoordinator leases;
	auto logger = log::Logger::discard();
	ShardWork work(*store, leases, "t", job, opts, logger);
	ShardReceipt receipt;
	auto input = work.large_window({}, {}, receipt);
	ASSERT_TRUE(input);
	ASSERT_TRUE(receipt.folded);
	EXPECT_LT(input->events_size(), 128);
	auto& report = *receipt.folded;
	EXPECT_EQ(report.coverage().accepted_events(), count);
	EXPECT_EQ(report.critical_path().duration().lower_ns(), 5 * count);
	EXPECT_EQ(report.critical_path().duration().upper_ns(), 5 * count);
	ASSERT_EQ(report.root_candidates_size(), 1);
	EXPECT_EQ(report.root_candidates(0).sequence(), 1u);
	pin_solver_policy(*input, {});
	seal_snapshot(*input, job.input_cutoff);
	input->clear_revision();
	report.set_snapshot_ref(sha256_hex(input->SerializeAsString()));
	*report.mutable_manifest() = input->manifest();
	RevisionStore artifacts(*store, "t", job);
	Publication commit{1, job.input_cutoff, sha256_hex(report.snapshot_ref() + report.SerializeAsString()),
	                   artifacts.seal(report, receipt)};
	EXPECT_EQ(artifacts.recover(commit, *input, report.snapshot_ref()).SerializeAsString(),
	          report.SerializeAsString());
	store->execute("ALTER TABLE " + db + ".causality_artifacts_v1 DELETE WHERE kind=9 AND digest='" +
	               receipt.results.front() + "' SETTINGS mutations_sync=1");
	EXPECT_THROW(artifacts.recover(commit, *input, report.snapshot_ref()), PublicationError);
}

TEST_F(WindowStorage, MissingFanInBranchCannotSealAnUpperBoundBeforeLateArrival) {
	using namespace causality;
	constexpr size_t lanes = 64, depth = 1024;
	fan_in(depth, lanes, true);
	LocalLeaseCoordinator leases;
	auto logger = log::Logger::discard();
	WorkerOptions opts;
	opts.partition = {8, 35000, "c", 1, true, true};
	opts.stage_results = true;
	ShardReceipt first;
	auto input = ShardWork(*store, leases, "t", job, opts, logger).large_window({}, {}, first);
	ASSERT_TRUE(input);
	EXPECT_FALSE(first.folded);
	ASSERT_TRUE(input->truncated());
	auto partial = solve(*input);
	EXPECT_NE(partial.status(), "COMPLETE");
	EXPECT_FALSE(partial.critical_path().duration().has_upper_ns());
	job.previous_snapshot_cutoff = job.input_cutoff;
	++job.revision;
	auto late = service("lane-0", depth, depth * 10);
	after(late, "lane-0", depth - 1);
	*batch.add_events() = std::move(late);
	flush(10000);
	job.input_cutoff = unix_nano(now());
	ShardReceipt next;
	auto updated = ShardWork(*store, leases, "t", job, opts, logger).large_window({}, {}, next);
	ASSERT_TRUE(updated);
	ASSERT_TRUE(next.folded);
	EXPECT_EQ(next.reused + 1, first.results.size());
	EXPECT_EQ(next.folded->root_candidates_size(), lanes);
	EXPECT_EQ(next.folded->coverage().accepted_events(), lanes * depth + 3);
	EXPECT_EQ(next.folded->critical_path().duration().lower_ns(), (depth + 2) * 5);
	EXPECT_EQ(next.folded->critical_path().duration().upper_ns(), (depth + 2) * 5);
}

TEST_F(WindowStorage, ConcurrentLargeRevisionAndLateDelivery) {
	using namespace causality;
	const bool external = std::getenv("ETRACE_LARGE_HA") != nullptr;
	const size_t count = external ? (std::getenv("ETRACE_MILLION") ? 1048576 : 262144) : 51200;
	job.request.set_end_ns(epoch + 20000000);
	const bool joined = external && std::getenv("ETRACE_FAN_IN");
	const size_t lanes = joined ? 1024 : 1;
	const size_t depth = count / lanes;
	const size_t rows = count + (joined ? lanes / 32 + 1 : 0);
	const size_t duration = (depth + (joined ? 2 : 0)) * 5;
	if (joined)
		fan_in(depth, lanes, false);
	else
		chain(count);
	LocalLeaseCoordinator leases;
	auto logger = log::Logger::discard();
	WorkerOptions opts;
	opts.partition = {8, 35000, "c", 1, true, true};
	opts.stage_results = true;
	opts.timeout = 90s;
	std::vector<std::jthread> workers;
	if (!external) {
		for (int i = 0; i < 2; ++i)
			workers.emplace_back([&, i](std::stop_token stop) {
				auto options = opts;
				options.worker_id = "local-" + std::to_string(i);
				run_worker(stop, *store, leases, "t", 100ms, {}, options, logger);
			});
	}
	const auto started = std::chrono::steady_clock::now();
	store->submit("t", job.id, job.request);
	auto wait = [&](uint64_t revision) {
		const auto deadline = std::chrono::steady_clock::now() + 180s;
		while (std::chrono::steady_clock::now() < deadline) {
			auto current = store->diagnosis("t", job.id, {});
			if (current && (current->graph_revision() >= revision || current->status() == "FAILED"))
				return *current;
			std::this_thread::sleep_for(200ms);
		}
		return v1::Diagnosis{};
	};
	auto first = wait(1);
	ASSERT_EQ(first.status(), "COMPLETE") << first.ShortDebugString().substr(0, 512);
	ASSERT_EQ(first.graph_revision(), 1u);
	ASSERT_EQ(first.critical_path().duration().upper_ns(), duration);
	ASSERT_EQ(first.root_candidates_size(), lanes);
	ASSERT_EQ(first.coverage().accepted_events(), rows);
	const auto published = std::chrono::steady_clock::now();
	if (external && std::getenv("ETRACE_LATE_BRANCH")) {
		while (!std::filesystem::exists("/tmp/etrace-allow-late")) {
			ASSERT_LT(std::chrono::steady_clock::now(), published + 45s);
			std::this_thread::sleep_for(100ms);
		}
	}
	const auto source = joined ? "lane-0" : "owner";
	auto late = service(source, depth + 1, (depth + 1) * 10);
	if (!external || std::getenv("ETRACE_LATE_BRANCH"))
		after(late, source, depth / 2 + 33);
	*batch.add_events() = late;
	batch.set_batch_id("late");
	const auto sent = std::chrono::steady_clock::now();
	store->write_facts("t", batch);
	auto next = wait(2);
	ASSERT_EQ(next.status(), "COMPLETE") << next.ShortDebugString().substr(0, 512);
	EXPECT_EQ(next.graph_revision(), 2u);
	EXPECT_NE(first.snapshot_ref(), next.snapshot_ref());
	EXPECT_EQ(next.coverage().accepted_events(), rows + 1);
	EXPECT_EQ(next.critical_path().duration().lower_ns(), duration);
	EXPECT_EQ(next.critical_path().duration().upper_ns(), duration);
	EXPECT_EQ(next.root_candidates_size(), lanes);
	size_t reused_ports = 0;
	if (external) {
		auto table = db + ".causality_artifacts_v1";
		auto fetch = store->artifacts("t", job.id, 2, next.manifest().cutoff_ns(), ArtifactKind::plan, 2);
		ASSERT_EQ(fetch.size(), 1u);
		v2::RevisionManifest manifest;
		ASSERT_TRUE(manifest.ParseFromString(fetch.front().data));
		reused_ports = manifest.reused_ports();
		EXPECT_GT(reused_ports, 0u);
		EXPECT_LT(reused_ports, static_cast<size_t>(manifest.ports_size()));
		store->execute("SELECT throwIf(uniqExact(digest)!=1) FROM " + table + " WHERE kind=6 AND revision=2");
	}
	size_t active = 0, changed = 0;
	ASSERT_EQ(first.stage_read().slices_size(), next.stage_read().slices_size());
	for (int i = 0; i < first.stage_read().slices_size(); ++i) {
		active += first.stage_read().slices(i).events() != 0;
		changed += first.stage_read().slices(i).digest() != next.stage_read().slices(i).digest();
	}
	EXPECT_EQ(changed, 1u);
	const auto elapsed = std::chrono::steady_clock::now();
	std::cout << "large_window rows=" << rows << " lanes=" << lanes << " path_ns=" << duration
	          << " leaves=" << next.stage_read().slices_size() << " reused_ports=" << reused_ports
	          << " active=" << active << " changed=" << changed
	          << " first_ms=" << std::chrono::duration_cast<std::chrono::milliseconds>(published - started).count()
	          << " late_ms=" << std::chrono::duration_cast<std::chrono::milliseconds>(elapsed - sent).count()
	          << std::endl;
	store->execute("SELECT throwIf(count()!=2 OR uniqExact(revision)!=2) FROM " + db +
	               ".causality_diagnoses_v1 WHERE kind=2");
	for (auto& worker : workers)
		worker.request_stop();
}

TEST_F(WindowStorage, FactAuthorityRejectsHolesAndReversesNewBatches) {
	namespace ch = storage::clickhouse;
	for (const auto& sql : ch::route_schema(settings))
		store->execute(sql);
	settings.retain_batch_ref = true;
	const auto at = unix_nano(now());
	settings.live_routes.push_back({"t", "bounded", "region-a", 7, 4, at - 86400000000000LL, at, true, true});
	EXPECT_THROW(ch::Store{settings}, std::exception);
	auto progress = db + ".causality_route_progress_v1";
	store->execute("INSERT INTO " + progress +
	               " (tenant,job,cluster_uid,route_epoch,buckets,begin_ns,end_ns,reverse_verified) SELECT "
	               "'t','bounded','region-a',7,4," +
	               std::to_string(at) + "-86400000000000+number*60000000000," + std::to_string(at) +
	               "-86400000000000+(number+1)*60000000000,1 FROM numbers(1440) WHERE number!=133 SETTINGS "
	               "insert_distributed_sync=1");
	EXPECT_THROW(ch::Store{settings}, std::exception);
	store->execute("INSERT INTO " + progress +
	               " (tenant,job,cluster_uid,route_epoch,buckets,begin_ns,end_ns,reverse_verified) SELECT "
	               "'t','bounded','region-a',7,4," +
	               std::to_string(at) + "-86400000000000+133*60000000000," + std::to_string(at) +
	               "-86400000000000+134*60000000000,1 SETTINGS insert_distributed_sync=1");
	settings.auto_migrate = false;
	store = std::make_unique<ch::Store>(settings);
	*batch.add_events() = make("zz", 1);
	store->execute("RENAME TABLE " + db + ".causality_events_v1 TO " + db + ".suspended");
	EXPECT_THROW(store->write_facts("t", batch), std::exception);
	store->execute("SELECT throwIf(count()!=1) FROM " + db + ".causality_events_v2");
	store->execute("RENAME TABLE " + db + ".suspended TO " + db + ".causality_events_v1");
	store->write_facts("t", batch);
	store->write_facts("t", batch);
	store->write_facts("other", batch);
	auto facts = db + ".causality_events_v2";
	store->execute(
	        "SELECT throwIf(uniqExact((received_ns,data))!=1 OR "
	        "countIf(virtual_bucket!=cityHash64(tenant,job,source)%4 OR tenant!='t')!=0) FROM " +
	        facts);
	if (settings.cluster.empty())
		store->execute("SELECT throwIf(count()!=1) FROM " + facts);
	auto routed = store->load("t", job, 32, 1 << 20);
	store->submit("t", job.id, job.request);
	EXPECT_EQ(store->pending("t", 8).size(), 1u);
	EXPECT_EQ(store->inventory("t", job, 2, 1000).partitions.size(), 2u);
	ASSERT_EQ(routed.events_size(), 1);
	auto rollback = settings;
	rollback.live_routes.clear();
	ch::Store restored(rollback);
	EXPECT_EQ(restored.load("t", job, 32, 1 << 20).SerializeAsString(), routed.SerializeAsString());
	EXPECT_EQ(restored.load("other", job, 32, 1 << 20).events_size(), 1);
	batch.set_batch_id("during-rollout");
	batch.clear_events();
	*batch.add_events() = make("legacy", 1, 25);
	restored.write_facts("t", batch);
	auto mixed = store->load("t", job, 32, 1 << 20);
	ASSERT_EQ(mixed.events_size(), 2);
	const auto end = unix_nano(now());
	ch::copy_route({}, *store, settings, {"t", "bounded", "region-a", 7, 4, at, end, true});
	settings.live_routes.front().end_ns = end;
	settings.live_routes.front().events_v2_write = false;
	ch::Store read_only(settings);
	EXPECT_EQ(read_only.load("t", job, 32, 1 << 20).SerializeAsString(), mixed.SerializeAsString());
	settings.live_routes.front().events_v2_write = true;
	ch::Store promoted(settings);
	EXPECT_EQ(promoted.load("t", job, 32, 1 << 20).SerializeAsString(),
	          restored.load("t", job, 32, 1 << 20).SerializeAsString());
}
TEST_F(WindowStorage, ShadowRouteReplaysAndRefusesAnExtraVariant) {
	namespace ch = storage::clickhouse;
	settings.retain_batch_ref = true;
	store = std::make_unique<storage::clickhouse::Store>(settings);
	*batch.add_events() = make("first", 1);
	*batch.add_events() = make("second", 2);
	store->write_facts("t", batch);
	store->write_facts("other", batch);
	ch::RouteSlice route{"t", "bounded", "region-a", 7, 4, epoch, unix_nano(now()), true};
	for (const auto& sql : ch::route_schema(settings))
		store->execute(sql);
	EXPECT_NO_THROW(ch::copy_route({}, *store, settings, route));
	EXPECT_NO_THROW(ch::copy_route({}, *store, settings, route));
	const auto routed = db + ".causality_events_v2";
	store->execute(
	        "SELECT throwIf(count()!=2 OR countIf(tenant!='t' OR virtual_bucket>=4 OR length(ingest_batch_ref)!=64 "
	        "OR route_epoch!=7)!=0) FROM " +
	        routed);
	store->execute("SELECT throwIf(count()!=2) FROM " + db + ".causality_events_restore_v1");
	store->execute("INSERT INTO " + routed + " SELECT * REPLACE ('corrupt' AS data) FROM " + routed + " LIMIT 1");
	EXPECT_THROW(ch::copy_route({}, *store, settings, route), std::exception);
	store->execute("SELECT throwIf(count()!=2) FROM " + db + ".causality_events_restore_v1");
	route.buckets = 16;
	EXPECT_THROW(ch::copy_route({}, *store, settings, route), std::exception);
}

TEST(FactRouting, RequiresFiniteRetentionAndFixedScope) {
	namespace ch = storage::clickhouse;
	auto end = unix_nano(now());
	ch::RouteSlice route{"t", "hot", "cluster", 4, 16, end - 1000000000, end, false};
	EXPECT_NO_THROW(route.validate());
	route.buckets = 5;
	EXPECT_THROW(route.validate(), Error);
	route.buckets = 4;
	route.begin_ns = end - 60000000001LL;
	EXPECT_THROW(route.validate(), Error);
	route.begin_ns = end - 1000000000;
	route.cluster_uid = "other /";
	EXPECT_THROW(route.validate(), Error);
}

TEST_F(WindowStorage, ReadOnlySchemaCheckRejectsMissingEvidenceColumnsWithoutRepairing) {
	EXPECT_NO_THROW(store->verify_schema());
	store->execute("ALTER TABLE " + storage::clickhouse::quote_ident(db) +
	               ".offcpu_events DROP COLUMN evidence_id");
	EXPECT_THROW(store->verify_schema(), Error);
	EXPECT_THROW(store->verify_schema(), Error);
}

TEST_F(WindowStorage, HistoricalTopologyCandidatesRequireExactGenerationScopeAndVisibility) {
	auto old = make("old", 1, -100);
	old.set_provider("etrace-storage");
	old.set_contract_revision(1);
	auto& b = *old.mutable_topology_binding();
	auto& device = *b.mutable_resource_b();
	device.set_kind("nvme");
	device.set_generation(9);
	device.set_scope("node");
	device.set_opaque_id("disk");
	*b.mutable_resource_a() = device;
	b.mutable_resource_a()->set_kind("storage_target");
	b.set_cluster("cluster");
	b.set_source("3fs-sentinel");
	b.set_policy_hash("p");
	b.set_snapshot_id("snapshot");
	b.set_mapping_quality("authoritative");
	b.set_generation(2);
	b.set_complete(true);
	b.set_relation("stored_on");
	b.set_observed_at_ns(epoch - 100);
	b.set_valid_from_ns(epoch - 200);
	b.set_valid_until_ns(epoch + 500);
	auto late = old;
	late.mutable_id()->set_source_instance("late");
	late.mutable_stamp()->set_normalized_ns(job.input_cutoff + 1);
	late.mutable_topology_binding()->set_observed_at_ns(job.input_cutoff + 1);
	late.mutable_topology_binding()->set_snapshot_id("correction");
	*batch.add_events() = old;
	*batch.add_events() = late;
	store->write_facts("tenant", batch);
	auto input = store->load("tenant", job, 64, 1 << 20);
	ASSERT_EQ(input.events_size(), 1);
	EXPECT_EQ(input.events(0).SerializeAsString(), old.SerializeAsString());
	EXPECT_EQ(input.input_cutoff_ns(), epoch - 100);
	v1::ImpactRequest request;
	request.add_job_ids("bounded");
	request.set_begin_ns(epoch);
	request.set_end_ns(epoch + 1000);
	request.set_input_cutoff_ns(job.input_cutoff);
	*request.mutable_resource() = device;
	auto result = store->candidates("tenant", request);
	EXPECT_EQ(result.jobs, std::vector<std::string>{"bounded"});
	EXPECT_EQ(result.topology_refs, std::vector<std::string>{"snapshot"});
	EXPECT_EQ(result.processed_until_ns, job.input_cutoff);
	EXPECT_TRUE(result.missing_shards.empty());
	ASSERT_EQ(result.physical_shards.size(), 1u);
	EXPECT_EQ(result.physical_shards.front().id(), 1u);
	EXPECT_TRUE(result.physical_shards.front().responded());
	EXPECT_EQ(result.physical_shards.front().processed_until_ns(), job.input_cutoff);
	settings.worker_contract_revision = 0;
	settings.auto_migrate = false;
	storage::clickhouse::Store legacy(settings);
	store->submit("tenant", job.id, job.request);
	EXPECT_TRUE(legacy.pending("tenant", 8).empty());
	EXPECT_EQ(store->pending("tenant", 8).size(), 1u);
	store->execute("TRUNCATE TABLE " + storage::clickhouse::quote_ident(db) + ".causality_index_progress_v1");
	auto lagging = store->candidates("tenant", request);
	EXPECT_FALSE(lagging.missing_shards.empty());
	ASSERT_EQ(lagging.physical_shards.size(), 1u);
	EXPECT_GT(lagging.physical_shards.front().missing_salts_size(), 0);
	EXPECT_EQ(lagging.physical_shards.front().processed_until_ns(), 0);
	EXPECT_EQ(lagging.processed_until_ns, 0);
	EXPECT_NE(std::ranges::find(lagging.boundaries, "resource_index_behind"), lagging.boundaries.end());
	store->execute("TRUNCATE TABLE " + storage::clickhouse::quote_ident(db) + ".causality_resource_index_v2");
	auto lost = store->candidates("tenant", request);
	EXPECT_FALSE(lost.missing_shards.empty());
	EXPECT_EQ(lost.processed_until_ns, 0);
	EXPECT_TRUE(store->candidates("another", request).jobs.empty());
	request.set_job_ids(0, "another");
	EXPECT_TRUE(store->candidates("tenant", request).jobs.empty());
	request.set_job_ids(0, "bounded");
	request.mutable_resource()->set_generation(10);
	EXPECT_TRUE(store->candidates("tenant", request).jobs.empty());
	request.mutable_resource()->set_generation(9);
	request.set_begin_ns(epoch + 500);
	EXPECT_TRUE(store->candidates("tenant", request).jobs.empty());
	store->execute("DROP TABLE " + storage::clickhouse::quote_ident(db) + ".causality_resource_index_mv_v2");
	store->execute("DROP TABLE " + storage::clickhouse::quote_ident(db) + ".causality_resource_index_v2");
	auto fallback = store->candidates("tenant", request);
	EXPECT_EQ(fallback.processed_until_ns, 0);
	EXPECT_EQ(fallback.boundaries, std::vector<std::string>{"resource_index_unavailable"});
}

TEST_F(WindowStorage, ScopedWorkerFiltersBeforeFairQueueLimit) {
	for (auto name : {"a", "b", "c"}) {
		job.request.set_job_id(name);
		store->submit("tenant", std::string(64, *name), job.request);
	}
	settings.worker_jobs = {"c"};
	settings.auto_migrate = false;
	storage::clickhouse::Store scoped(settings);
	auto pending = scoped.pending("tenant", 1);
	ASSERT_EQ(pending.size(), 1u);
	EXPECT_EQ(pending.front().request.job_id(), "c");
	EXPECT_GT(pending.front().oldest_pending_ns, 0);
	EXPECT_GE(pending.front().queued_ns, 0);
	EXPECT_EQ(store->pending("tenant", 8).size(), 3u);
}

TEST_F(WindowStorage, QueuedImpactsAreVisibleOnlyToAuthorizedSubmitter) {
	query::ImpactService svc(*store, "tenant");
	query::AccessScope scope{"credential", {"bounded", "other"}, false, true};
	v1::ImpactRequest req;
	req.set_begin_ns(job.request.begin_ns());
	req.set_end_ns(job.request.end_ns());
	req.set_direction("downstream");
	req.set_max_targets(1);
	req.add_job_ids("bounded");
	req.add_job_ids("other");
	auto* r = req.mutable_resource();
	r->set_kind("nvme");
	r->set_scope("node");
	r->set_generation(1);
	r->set_opaque_id("disk");
	EXPECT_THROW(svc.submit(req, nullptr, "operator"), query::ImpactError);
	EXPECT_TRUE(store->pending("tenant", 8).empty());
	auto spoofed = req;
	spoofed.mutable_index_status()->set_processed_until_ns(req.end_ns());
	EXPECT_THROW(svc.submit(spoofed, &scope, "principal"), query::ImpactError);
	auto id = svc.submit(req, &scope, "principal");
	auto page = svc.read(id, &scope, "principal", "");
	ASSERT_TRUE(page.request.has_index_status());
	EXPECT_EQ(page.request.index_status().processed_until_ns(), page.request.input_cutoff_ns());
	EXPECT_TRUE(page.request.index_status().missing_shards().empty());
	EXPECT_TRUE(page.request.index_status().used_fallback());
	EXPECT_EQ(page.status, "RUNNING");
	EXPECT_TRUE(page.targets.empty());
	auto pending = store->pending("tenant", 8);
	ASSERT_EQ(pending.size(), 2u);
	for (auto& item : pending) {
		EXPECT_EQ(item.input_cutoff, page.request.input_cutoff_ns());
		EXPECT_EQ(item.input_cutoff, item.request.impact().input_cutoff_ns());
	}
	EXPECT_THROW(svc.read(id, &scope, "other-principal", ""), query::ImpactError);
	for (auto& item : pending) {
		v1::Diagnosis out;
		out.set_tenant("tenant");
		out.set_job_id(item.request.job_id());
		out.set_status("COMPLETE");
		out.set_graph_revision(1);
		out.set_snapshot_ref(sha256_hex(item.id));
		auto& summary = *out.mutable_impact_summary();
		*summary.mutable_filter() = item.request.impact();
		for (int i = 1; i <= 2; ++i) {
			auto& target = *summary.add_targets()->mutable_target();
			target.set_source_instance(item.id);
			target.set_sequence(i);
		}
		store->publish("tenant", item, out, out.snapshot_ref());
	}
	page = svc.read(id, &scope, "principal", "");
	ASSERT_EQ(page.targets.size(), 1u);
	ASSERT_FALSE(page.next_cursor.empty());
	const auto next = svc.read(id, &scope, "principal", page.next_cursor);
	ASSERT_EQ(next.targets.size(), 1u);
	EXPECT_EQ(next.targets.front().target.target().sequence(), 2u);
	ASSERT_TRUE(store->cancel("tenant", page.targets.front().diagnosis));
	EXPECT_THROW(svc.read(id, &scope, "principal", page.next_cursor), query::ImpactError);
	scope.cross_job_impacts = false;
	EXPECT_THROW(svc.read(id, &scope, "principal", ""), query::ImpactError);
}

TEST_F(WindowStorage, OverlappingIntervalsUseHalfOpenBoundaries) {
	*batch.add_events() = make("overlap", 1, -4);
	*batch.add_events() = make("outside", 1, -5);
	*batch.add_events() = make("right", 1, 10000000);
	store->write_facts("tenant", batch);
	auto input = store->load("tenant", job, 10, 8192);
	ASSERT_EQ(input.events_size(), 1);
	EXPECT_EQ(input.events(0).id().source_instance(), "overlap");
	*input.mutable_target() = input.events(0).id();
	auto out = causality::solve(input);
	EXPECT_EQ(out.coverage().accepted_events(), 1u);
	EXPECT_EQ(out.status(), "PARTIAL");
}

TEST_F(WindowStorage, MissingImmutableInputNeverFallsBackToLiveTable) {
	store->submit("tenant", job.id, job.request);
	*batch.add_events() = make("zz", 1);
	store->write_facts("tenant", batch);
	auto input = store->load("tenant", job, 10, 8192);
	auto out = causality::solve(input);
	input.clear_revision();
	auto hash = sha256_hex(input.SerializeAsString());
	out.set_snapshot_ref(hash);
	store->publish("tenant", job, out, hash);
	EXPECT_FALSE(store->snapshot("tenant", job.id, 1, 10, 8192));
}

TEST_F(WindowStorage, DistinguishesWindowBoundariesFromMissingSequences) {
	*batch.add_events() = make("zz", 1, 1);
	*batch.add_events() = make("zz", 2, 20000000);
	*batch.add_events() = make("zz", 3, 3);
	store->write_facts("tenant", batch);
	auto input = store->load("tenant", job, 10, 8192);
	EXPECT_EQ(input.events_size(), 2);
	EXPECT_EQ(causality::solve(input).coverage().sources_with_gaps(), 0);
	batch.clear_events();
	*batch.add_events() = make("zz", 5, 5);
	store->write_facts("tenant", batch);
	input = store->load("tenant", job, 10, 8192);
	EXPECT_EQ(causality::solve(input).coverage().sources_with_gaps(), 1);
}
TEST_F(WindowStorage, LateDeliveryGapCoversItsOriginalWindow) {
	*batch.add_events() = make("zz", 1, 1);
	auto gap = make("delivery", 2, 20000000);
	gap.mutable_gap()->set_affected_source("zz");
	gap.mutable_gap()->set_first_time_ns(epoch + 1);
	gap.mutable_gap()->set_last_time_ns(epoch + 5);
	gap.mutable_gap()->set_first_missing(2);
	gap.mutable_gap()->set_last_missing(2);
	gap.mutable_gap()->set_reason("fact_spool_eviction");
	*batch.add_events() = gap;
	store->write_facts("tenant", batch);
	auto input = store->load("tenant", job, 10, 8192);
	EXPECT_GT(causality::solve(input).coverage().sources_with_gaps(), 0);
}
TEST_F(WindowStorage, AcceptedEventsIncludeInWindowCapabilitySnapshots) {
	*batch.add_events() = make("zz", 1);
	auto status = make("capabilities", 1, 20);
	status.mutable_capabilities()->mutable_telemetry()->set_policy_state("STATIC");
	*batch.add_events() = status;
	store->write_facts("tenant", batch);
	auto input = store->load("tenant", job, 10, 8192);
	ASSERT_EQ(input.events_size(), 2);
	EXPECT_EQ(std::ranges::count_if(input.events(), [](const auto& e) { return e.has_capabilities(); }), 1);
	const auto result = causality::solve(input);
	EXPECT_EQ(result.coverage().accepted_events(), 2u);
	EXPECT_EQ(result.coverage().rejected_events(), 0u);
}

TEST_F(WindowStorage, ResolvesOriginalWaitOnlyThroughAuthorizedPublishedGraph) {
	model::Batch raw;
	raw.id = "raw";
	raw.resource.node = "node";
	raw.resource.agent_id = "a";
	raw.evidence_job = "bounded";
	raw.evidence_tenant = "tenant";
	raw.window_start = from_unix_nano(epoch);
	raw.window_end = raw.window_start + 1ms;
	auto& row = raw.events.emplace_back();
	row.start = raw.window_start + 10ns;
	row.end = row.start + 5ns;
	row.task.pid = 17;
	row.task.tid = 18;
	row.task.pod.uid = "pod-uid";
	row.task.pod.name = "trainer";
	row.stack.push_back({.function = "synchronize"});
	row.chain.emplace_back().wake_stack.push_back({.function = "notify"});
	row.reason = model::OffCPUReason::gpu;
	row.gpu = {42, 3};
	row.trace.trace_id[0] = 0xff;
	row.trace.span_id[0] = 0xa1;
	row.evidence_id = model::offcpu_evidence_id(raw, raw.evidence_job, 0);
	auto event = make("zz", 1);
	event.set_provider("etrace.offcpu");
	event.set_trace_id(row.trace.trace_id.data(), 16);
	event.set_span_id(row.trace.span_id.data(), 8);
	event.mutable_stamp()->set_domain("unix");
	event.mutable_stamp()->set_raw_ns(epoch + 10);
	auto& obs = *event.mutable_observation();
	obs.set_kind(v1::ObservedInterval::GPU_HOST_WAIT);
	obs.set_evidence_ref(row.evidence_id);
	*obs.mutable_end() = event.stamp();
	obs.mutable_end()->set_raw_ns(epoch + 15);
	obs.mutable_end()->set_normalized_ns(epoch + 15);
	*batch.add_events() = event;
	store->submit("tenant", job.id, job.request);
	store->write_facts("tenant", batch);
	auto input = store->load("tenant", job, 10, 8192);
	auto report = causality::solve(input);
	ASSERT_EQ(report.nodes_size(), 1);
	ASSERT_EQ(report.nodes(0).evidence_ref(), row.evidence_id);
	input.clear_revision();
	const auto data = input.SerializeAsString();
	const auto hash = sha256_hex(data);
	report.set_snapshot_ref(hash);
	store->save_artifact("tenant", job.id, 1, job.input_cutoff, causality::ArtifactKind::input, {hash, data});
	store->publish("tenant", job, report, hash);

	query::Service svc(*store);
	query::HandlerOptions options;
	options.auth.scoped_tokens = {{"reader", {"bounded"}, true}, {"other", {"elsewhere"}, true}};
	query::Handler handler(svc, nullptr, options, log::Logger::discard());
	httplib::Server server;
	handler.routes(server);
	struct WaitStore final : storage::EvidenceReader {
		explicit WaitStore(storage::EvidenceReader& source) : source(source) {}
		storage::EvidenceLookup lookup_evidence(const storage::EvidenceKey& key) override {
			if (unavailable)
				throw Error("evidence read unavailable");
			return source.lookup_evidence(key);
		}
		storage::EvidenceReader& source;
		std::atomic<bool> unavailable{false};
	} evidence(*store);
	query::DiagnosisRoutes routes(*store, "tenant", log::Logger::discard(), handler.auth(), {}, false, {}, nullptr,
	                              &evidence);
	routes.routes(server);
	int port = server.bind_to_any_port("127.0.0.1");
	ASSERT_GT(port, 0);
	std::jthread listener([&] { server.listen_after_bind(); });
	server.wait_until_ready();
	struct Stop {
		httplib::Server& server;
		~Stop() { server.stop(); }
	} stop{server};
	httplib::Client client("127.0.0.1", port);
	client.set_connection_timeout(2, 0);
	client.set_read_timeout(4, 0);
	const httplib::Headers reader{{"Authorization", "Bearer reader"}}, other{{"Authorization", "Bearer other"}};
	const auto path = "/api/v1/diagnoses/" + job.id + "/evidence?ref=";
	const auto url = path + row.evidence_id + "&revision=1";
	EXPECT_EQ(client.Get(url, other)->status, 404);
	EXPECT_EQ(client.Get(path + row.evidence_id, reader)->status, 400);
	EXPECT_EQ(client.Get(path + std::string(64, 'b') + "&revision=1", reader)->status, 404);
	auto get = [&] {
		auto result = client.Get(url, reader);
		if (!result || result->status != 200)
			throw Error("raw evidence request failed");
		return nlohmann::json::parse(result->body);
	};
	const auto profile = url + "&format=pprof";
	EXPECT_EQ(client.Get(profile, other)->status, 404);
	EXPECT_EQ(client.Get(profile, reader)->status, 404);
	auto page = client.Get("/api/v1/diagnoses/" + job.id + "/graph?type=nodes&revision=1", reader);
	ASSERT_TRUE(page);
	auto graph = nlohmann::json::parse(page->body);
	EXPECT_EQ(graph["nodes"][0]["trace_id"], row.trace.trace_id_hex());
	EXPECT_EQ(graph["nodes"][0]["span_id"], row.trace.span_id_hex());
	EXPECT_EQ(get()["status"], "MISSING");
	evidence.unavailable = true;
	auto unavailable = client.Get(profile, reader);
	ASSERT_TRUE(unavailable);
	EXPECT_EQ(unavailable->status, 503);
	EXPECT_EQ(nlohmann::json::parse(unavailable->body)["error"], "PROFILE_BACKEND_UNAVAILABLE");
	EXPECT_EQ(client.Get(profile, other)->status, 404);
	evidence.unavailable = false;
	store->write_batch(raw);
	store->write_batch(raw);
	auto response = get();
	EXPECT_EQ(response["status"], "AVAILABLE");
	EXPECT_EQ(response["event"]["stack"][0], "synchronize");
	EXPECT_EQ(response["event"]["chain"][0]["wake_stack"][0], "notify");
	EXPECT_EQ(response["event"]["pod_uid"], "pod-uid");
	EXPECT_EQ(response["event"]["gpu_launches"], 3);
	EXPECT_EQ(
	        client.Get("/api/v1/offcpu/profile?node=node&pid=17&tid=18&at_ns=" + std::to_string(epoch + 10), reader)
	                ->status,
	        403);
	EXPECT_EQ(query::find_wait(*store, "node", 17, 18, epoch + 10).state, storage::EvidenceState::available);
	EXPECT_EQ(query::find_wait(*store, "node", 17, 19, epoch + 10).state, storage::EvidenceState::missing);
	auto download = client.Get(profile, reader);
	ASSERT_TRUE(download);
	EXPECT_EQ(download->status, 200);
	EXPECT_EQ(download->get_header_value("Content-Type"), "application/octet-stream");
	EXPECT_TRUE(download->body.starts_with("\x1f\x8b"));
	EXPECT_EQ(response["event"]["trace_id"], row.trace.trace_id_hex());
	storage::EvidenceKey key{"tenant", "bounded", "node", row.evidence_id, epoch + 10};
	auto other_key = key;
	other_key.tenant = "other";
	EXPECT_EQ(store->lookup_evidence(other_key).state, storage::EvidenceState::missing);
	other_key = key;
	other_key.job = "other";
	EXPECT_EQ(store->lookup_evidence(other_key).state, storage::EvidenceState::missing);
	other_key = key;
	other_key.start_ns = unix_nano(now() - 24h * (settings.ttl_days + 1));
	EXPECT_EQ(store->lookup_evidence(other_key).state, storage::EvidenceState::expired);
}

TEST_F(WindowStorage, EvidenceHealthUsesScopedHeartbeatsAndKeepsTimeoutDistinct) {
	auto heartbeat = [&](std::string id, int64_t delta) -> v1::CaptureTelemetry* {
		auto* event = batch.add_events();
		*event = make(id, 1, delta);
		auto* stats = event->mutable_capabilities()->mutable_telemetry();
		stats->set_clock_source("ptp");
		stats->set_clock_synced(true);
		return stats;
	};
	heartbeat("delayed", -60000000000)->set_total_gaps(1);
	heartbeat("conflict", 5)->set_clock_synced(false);
	heartbeat("lost", 10)->set_lost_records(4);
	heartbeat("limited", 15)->set_policy_state("DEGRADED");
	store->write_facts("tenant", batch);
	store->submit("tenant", job.id, job.request);
	query::Service svc(*store);
	query::HandlerOptions options;
	options.auth.scoped_tokens = {{"reader", {"bounded"}, true}, {"other", {"elsewhere"}, true}};
	query::Handler handler(svc, nullptr, options, log::Logger::discard());
	httplib::Server server;
	handler.routes(server);
	query::DiagnosisRoutes diagnoses(*store, "tenant", log::Logger::discard(), handler.auth(), {}, false);
	diagnoses.routes(server);
	int port = server.bind_to_any_port("127.0.0.1");
	ASSERT_GT(port, 0);
	std::jthread listener([&] { server.listen_after_bind(); });
	server.wait_until_ready();
	struct Stop {
		httplib::Server& server;
		~Stop() { server.stop(); }
	} stop{server};
	httplib::Client client("127.0.0.1", port);
	client.set_connection_timeout(2, 0);
	client.set_read_timeout(4, 0);
	const httplib::Headers reader{{"Authorization", "Bearer reader"}}, other{{"Authorization", "Bearer other"}};
	const auto path = "/api/v1/diagnoses/" + job.id;
	const auto caps = "/api/v1/capabilities?node=node&job_id=bounded";
	EXPECT_EQ(client.Get(caps, other)->status, 403);
	EXPECT_EQ(client.Get(path, other)->status, 404);
	auto get = [&](const std::string& url) {
		auto result = client.Get(url, reader);
		if (!result || result->status != 200)
			throw Error("health request failed");
		return nlohmann::json::parse(result->body);
	};
	auto response = get(caps);
	ASSERT_EQ(response["observations"].size(), 4u);
	std::map<std::string, std::string> expected{{"delayed", "STALE"},
	                                            {"lost", "LOSS_REPORTED"},
	                                            {"limited", "DEGRADED"},
	                                            {"conflict", "CLOCK_UNKNOWN"}};
	for (auto& row : response["observations"]) {
		EXPECT_EQ(row["job_id"], "bounded");
		EXPECT_EQ(row["health"]["state"], expected.at(row["event"]["source_instance"].get<std::string>()));
		EXPECT_TRUE(row["stamp"]["normalized_ns"].is_string());
	}
	EXPECT_EQ(get("/api/v1/capabilities?node=absent&job_id=bounded")["health"]["state"], "NO_OBSERVATION");
	EXPECT_EQ(get(path)["evidence_health"]["state"], "QUEUED");
	store->fail_job("tenant", job, "diagnosis_timeout", 0);
	const auto failed = get(path + "?revision=1");
	EXPECT_EQ(failed["status"], "FAILED");
	EXPECT_EQ(failed["evidence_health"]["state"], "TIMED_OUT");
}

TEST_F(WindowStorage, TenantBacklogCannotStarveOrPopulateAnotherTenantsWindow) {
	for (char suffix = 'a'; suffix <= 'f'; ++suffix)
		store->submit("busy", std::string(64, suffix), job.request);
	auto other = job.request;
	*other.mutable_target() = make("quiet", 1).id();
	store->submit("quiet", job.id, other);
	*batch.add_events() = make("zz", 1);
	store->write_facts("busy", batch);
	batch.clear_events();
	*batch.add_events() = make("quiet", 1);
	store->write_facts("quiet", batch);
	auto busy = store->pending("busy", 4);
	ASSERT_EQ(busy.size(), 2u);
	for (const auto& task : busy)
		EXPECT_EQ(task.request.target().source_instance(), "zz");
	auto quiet = store->pending("quiet", 4);
	ASSERT_EQ(quiet.size(), 1u);
	ASSERT_EQ(quiet.front().id, job.id);
	ASSERT_EQ(quiet.front().request.target().source_instance(), "quiet");
	auto input = store->load("quiet", quiet.front(), 10, 8192);
	ASSERT_EQ(input.events_size(), 1);
	EXPECT_EQ(input.events(0).id().source_instance(), "quiet");
	store->cancel("busy", job.id);
	EXPECT_EQ(store->pending("quiet", 4).size(), 1u);
	EXPECT_TRUE(store->pending("absent", 4).empty());
	EXPECT_FALSE(store->diagnosis("absent", job.id, {}));
}
TEST_F(WindowStorage, ImpactBenefitRequiresMatchingValidationAndLivePinnedPublication) {
	job.request.clear_target();
	auto* filter = job.request.mutable_impact();
	filter->set_input_cutoff_ns(job.input_cutoff);
	auto& device = *filter->mutable_resource();
	device.set_kind("nvme");
	device.set_generation(1);
	device.set_scope("node");
	device.set_opaque_id("disk");
	store->submit("tenant", job.id, job.request);
	*batch.add_events() = make("zz", 1);
	store->write_facts("tenant", batch);
	auto input = store->load("tenant", job, 10, 8192);
	input.clear_revision();
	const auto data = input.SerializeAsString(), hash = sha256_hex(data);
	store->save_artifact("tenant", job.id, 1, job.input_cutoff, causality::ArtifactKind::input, {hash, data});
	input.set_revision(1);
	*input.mutable_target() = input.events(0).id();
	auto record = query::testing::approved(input, {"zz", 1, 2}, 5, 3);
	v1::Diagnosis out;
	out.set_snapshot_ref(hash);
	out.set_job_id("bounded");
	out.set_tenant("tenant");
	out.set_status("COMPLETE");
	out.set_graph_revision(1);
	*out.mutable_impact_summary()->mutable_filter() = *filter;
	auto& target = *out.mutable_impact_summary()->add_targets();
	target.set_strongest_claim("L2");
	*target.mutable_target() = input.target();
	*target.add_witness_refs()->mutable_event() = input.target();
	target.mutable_delay_ns()->set_lower_ns(2);
	target.mutable_delay_ns()->set_upper_ns(3);
	for (int i = 1; i <= 4; ++i)
		*target.add_control_refs() = make("control", i).id();
	store->publish("tenant", job, out, hash);
	auto validate = [&](const std::string& ref) {
		auto result = target;
		query::SimulationService service(*store, "tenant", {record}, false, query::testing::publication());
		service.validate_impact(job.id, "bounded", ref, result, {});
		return result;
	};
	EXPECT_FALSE(validate(std::string(64, '0')).has_benefit_ns());
	auto validated = validate(hash);
	ASSERT_EQ(validated.strongest_claim(), "L3") << validated.DebugString();
	EXPECT_EQ(validated.benefit_ns().lower_ns(), 2);
	EXPECT_FALSE(validated.validation_ref().empty());
	auto single = record;
	record = query::testing::approved(input, {.match_operation = "RESOURCE_SERVICE", .speedup_percent = 40}, 5, 3);
	auto by_class = validate(hash);
	{
		auto policy = query::testing::publication();
		policy.active_digests = {sha256_hex(record.serialize()), sha256_hex(single.serialize())};
		query::SimulationService many(*store, "tenant", {record, single}, true, policy);
		auto result = target;
		many.validate_impact(job.id, "bounded", hash, result, {});
		ASSERT_EQ(result.strongest_claim(), "L3") << result.DebugString();
		query::SimulationService restarted(*store, "tenant", {}, true, policy);
		auto replay = target;
		restarted.validate_impact(job.id, "bounded", hash, replay, {});
		EXPECT_EQ(replay.SerializeAsString(), result.SerializeAsString());
	}
	ASSERT_EQ(by_class.strongest_claim(), "L3") << by_class.DebugString();
	EXPECT_EQ(by_class.benefit_ns().lower_ns(), 2);
	record.validation.expanded_targets_digest = std::string(64, 'f');
	EXPECT_FALSE(validate(hash).has_benefit_ns());
	record = std::move(single);
	record.validation.revoked = true;
	EXPECT_FALSE(validate(hash).has_benefit_ns());
	record.validation.revoked = false;
	ASSERT_TRUE(store->cancel("tenant", job.id));
	EXPECT_FALSE(validate(hash).has_benefit_ns());
}
TEST_F(WindowStorage, HistoricalPredictionRechecksMonitoringCostAfterThresholdChange) {
	store->submit("tenant", job.id, job.request);
	auto& event = *batch.add_events();
	event = make("zz", 1);
	auto& end = *event.mutable_execution()->mutable_end();
	end.set_raw_ns(event.stamp().raw_ns() + 100);
	end.set_normalized_ns(event.stamp().normalized_ns() + 100);
	store->write_facts("tenant", batch);
	auto input = store->load("tenant", job, 10, 8192);
	auto report = causality::solve(input);
	ASSERT_EQ(report.status(), "COMPLETE");
	auto record = query::testing::approved(input, {"zz", 1, 20}, 100, 80);
	auto& evidence = record.validation;
	evidence.plan_digest = sha256_hex("monitoring-cost");
	for (auto* split : {&evidence.training, &evidence.holdout}) {
		for (size_t i = 0; i < split->size(); ++i) {
			auto& row = split->at(i);
			row.unmonitored_ns = 93;
			row.control_ns = split == &evidence.training ? 103 : 97;
			row.scenario_ns = row.control_ns - 20;
			row.job_id = row.run_id;
			row.launch = causality::validation::LaunchProof{row.time_block, row.time_block, row.run_id,
			                                                i % 2 ? "AB" : "BA", true};
		}
	}
	input.clear_revision();
	const auto data = input.SerializeAsString(), hash = sha256_hex(data);
	store->save_artifact("tenant", job.id, job.revision, job.input_cutoff, causality::ArtifactKind::input,
	                     {hash, data});
	store->publish("tenant", job, report, hash);
	auto policy = query::testing::publication();
	policy.minimum_release_pairs = 8;
	policy.active_digests = {sha256_hex(record.serialize())};
	query::SimulationService publisher(*store, "tenant", {record}, true, policy);
	const auto latest = store->diagnosis("tenant", job.id, {});
	ASSERT_TRUE(latest);
	auto result = publisher.run(job.id, *latest, record.changes(), {});
	ASSERT_TRUE(result.has_signed_delta_ns()) << result.DebugString();
	const auto scenario = sha256_hex(record.scenario_key());
	const auto initial = publisher.history(job.id, job.revision, scenario);
	ASSERT_EQ(initial.size(), 1u);
	EXPECT_TRUE(initial[0].invalidation_reason.empty());
	policy.max_relative_error = 0.05;
	query::SimulationService restarted(*store, "tenant", {}, true, policy);
	const auto after = restarted.history(job.id, job.revision, scenario);
	ASSERT_EQ(after.size(), 1u);
	EXPECT_EQ(after[0].invalidation_reason, "monitoring_cost_drift");
}

TEST_F(WindowStorage, CalibrationRemainsBoundAfterQueryRestart) {
	store->submit("tenant", job.id, job.request);
	*batch.add_events() = make("zz", 1);
	store->write_facts("tenant", batch);
	auto input = store->load("tenant", job, 10, 8192);
	auto out = causality::solve(input);
	ASSERT_EQ(out.status(), "COMPLETE") << out.DebugString();
	const auto record = query::testing::approved(input, {"zz", 1, 2}, 5, 3);
	const auto scenario = sha256_hex(record.scenario_key());
	input.clear_revision();
	auto data = input.SerializeAsString();
	auto hash = sha256_hex(data);
	store->save_artifact("tenant", job.id, job.revision, job.input_cutoff, causality::ArtifactKind::input,
	                     {hash, data});
	store->publish("tenant", job, out, hash);
	auto attempt = [&](std::vector<query::Calibration> records, int amount, bool persistent,
	                   std::string expected_rejection = {}) {
		query::Service svc(*store);
		query::HandlerOptions options;
		options.auth.tokens = {"operator"};
		options.auth.scoped_tokens = {{"reader", {"bounded"}, true}, {"other", {"elsewhere"}, true}};
		query::Handler handler(svc, nullptr, options, log::Logger::discard());
		httplib::Server server;
		handler.routes(server);
		auto policy = query::testing::publication();
		if (persistent && expected_rejection != "missing_independent_holdout")
			policy.active_digests.push_back(sha256_hex(record.serialize()));
		telemetry::Registry registry(false);
		query::DiagnosisRoutes diagnoses(*store, "tenant", log::Logger::discard(), handler.auth(), records,
		                                 persistent, policy, &registry);
		diagnoses.routes(server);
		int port = server.bind_to_any_port("127.0.0.1");
		ASSERT_GT(port, 0);
		std::jthread listener([&] { server.listen_after_bind(); });
		server.wait_until_ready();
		struct StopServer {
			httplib::Server& server;
			~StopServer() { server.stop(); }
		} guard{server};
		httplib::Client client("127.0.0.1", port);
		client.set_connection_timeout(2, 0);
		client.set_read_timeout(4, 0);
		auto request = nlohmann::json::parse(
		        R"({"graph_revision":1,"interventions":[{"event":{"source_instance":"zz","sequence":1},"reduction_ns":1}]})");
		request["interventions"][0]["reduction_ns"] = amount;
		auto result = client.Post("/api/v1/diagnoses/" + job.id + "/simulate",
		                          httplib::Headers{{"Authorization", "Bearer operator"}}, request.dump(),
		                          "application/json");
		ASSERT_TRUE(result);
		ASSERT_EQ(result->status, 200) << result->body;
		auto body = nlohmann::json::parse(result->body);
		if (amount == 2 && persistent && expected_rejection.empty()) {
			EXPECT_EQ(body["benefit_ns"], "2") << result->body;
			EXPECT_EQ(body["signed_delta_ns"], "2");
			EXPECT_EQ(body["scenario_key"], scenario);
		} else {
			EXPECT_TRUE(body["benefit_ns"].is_null()) << result->body;
			EXPECT_TRUE(body.at("signed_delta_ns").is_null());
			ASSERT_FALSE(body.at("rejection_reasons").empty());
			if (!expected_rejection.empty()) {
				EXPECT_EQ(body.at("rejection_reasons").at(0), expected_rejection);
			}
		}
		EXPECT_NE(registry.text().find("etrace_simulation_decisions_total"), std::string::npos);
		const auto path = "/api/v1/diagnoses/" + job.id + "/simulations/" + scenario + "?revision=1";
		auto history = client.Get(path, httplib::Headers{{"Authorization", "Bearer reader"}});
		ASSERT_TRUE(history);
		ASSERT_EQ(history->status, 200) << history->body;
		const auto predictions = nlohmann::json::parse(history->body).at("predictions");
		ASSERT_EQ(predictions.size(), 1u);
		EXPECT_EQ(predictions[0].at("validation_ref"), sha256_hex(record.serialize()));
		if (expected_rejection == "calibration_revoked") {
			EXPECT_EQ(predictions[0].at("invalidated"), true);
			EXPECT_EQ(predictions[0].at("invalidation_reason"), "calibration_revoked");
		}
		auto denied = client.Get(path, httplib::Headers{{"Authorization", "Bearer other"}});
		ASSERT_TRUE(denied);
		EXPECT_EQ(denied->status, 404);
		request["calibrated"] = true;
		auto forged = client.Post("/api/v1/diagnoses/" + job.id + "/simulate",
		                          httplib::Headers{{"Authorization", "Bearer operator"}}, request.dump(),
		                          "application/json");
		ASSERT_TRUE(forged);
		EXPECT_EQ(forged->status, 400);
	};
	attempt({record}, 2, true);
	attempt({}, 2, true);
	attempt({}, 3, true);
	attempt({}, 2, false);
	attempt({}, 2, true, "missing_independent_holdout");
	auto revoked = record;
	revoked.validation.revoked = true;
	attempt({revoked}, 2, true, "calibration_revoked");
	attempt({query::Calibration{job.id, 1, 5, 3, "zz", 1, 2}}, 2, true, "missing_independent_holdout");
}

TEST_F(WindowStorage, MissingRequestOrLaggingRevisionIsNotAContentConflict) {
	auto lagging = [&] {
		try {
			store->publish("tenant", job, {}, "hash");
			FAIL() << "missing request or previous revision was silently accepted";
		} catch (const causality::RequestConflict&) {
			FAIL() << "temporary invisibility must be retryable";
		} catch (const Error& failure) {
			EXPECT_NE(std::string(failure.what()).find("not visible"), std::string::npos);
		}
	};
	lagging();
	store->submit("tenant", job.id, job.request);
	job.revision = 2;
	lagging();
}

TEST_F(WindowStorage, CancelBeforeVisibilityPreservesCancellation) {
	store->submit("tenant", job.id, job.request);
	*batch.add_events() = make("zz", 1);
	store->write_facts("tenant", batch);
	auto input = store->load("tenant", job, 10, 8192);
	auto result = causality::solve(input);
	input.clear_revision();
	ASSERT_TRUE(store->cancel("tenant", job.id));
	store->publish("tenant", job, result, sha256_hex(input.SerializeAsString()));
	auto observed = store->diagnosis("tenant", job.id, {});
	ASSERT_TRUE(observed);
	EXPECT_EQ(observed->status(), "CANCELLED");
}
TEST_F(WindowStorage, FailedRevisionDoesNotHideEarlierSuccess) {
	store->submit("tenant", job.id, job.request);
	*batch.add_events() = make("zz", 1);
	store->write_facts("tenant", batch);
	auto input = store->load("tenant", job, 10, 8192);
	auto result = causality::solve(input);
	input.clear_revision();
	auto hash = sha256_hex(input.SerializeAsString());
	store->publish("tenant", job, result, hash);
	job.revision = 2;
	job.previous_input_hash = hash;
	store->fail_job("tenant", job, "publication_unconfirmed", unix_nano(now()) + 10000000000LL);
	auto retry = store->diagnosis("tenant", job.id, 2);
	ASSERT_TRUE(retry);
	EXPECT_EQ(retry->status(), "RETRYING");
	EXPECT_EQ(retry->attempt(), 1);
	job.attempts++;
	store->fail_job("tenant", job, "publication_unconfirmed", 0);
	auto failed = store->diagnosis("tenant", job.id, 2);
	ASSERT_TRUE(failed);
	EXPECT_EQ(failed->status(), "FAILED");
	EXPECT_EQ(failed->attempt(), 2);
	auto latest = store->diagnosis("tenant", job.id, {});
	ASSERT_TRUE(latest);
	EXPECT_EQ(latest->SerializeAsString(), result.SerializeAsString());
	EXPECT_FALSE(store->diagnosis("other", job.id, 2));
	EXPECT_FALSE(store->diagnosis("tenant", job.id, 3));
}
TEST_F(WindowStorage, CancellationStopsDescendantPlansAndScopedReads) {
	store->submit("tenant", job.id, job.request);
	auto cmd = job.request;
	cmd.set_parent_id(job.id);
	cmd.set_round(1);
	auto child = std::string(64, 'c');
	store->submit("tenant", child, cmd);
	ASSERT_TRUE(store->cancel("tenant", job.id));
	EXPECT_TRUE(store->cancelled("tenant", child));
	EXPECT_FALSE(store->cancelled("other", child));
	EXPECT_TRUE(store->pending("tenant", 8).empty());
}
TEST_F(WindowStorage, PrioritizesTargetAndPredecessorOnOverflow) {
	for (int i = 1; i <= 32; i++)
		*batch.add_events() = make("noise", i);
	auto e = make("zz", 1, 100);
	auto& d = *e.add_dependencies();
	d.set_relation(v1::EXECUTION_ORDER);
	*d.mutable_prerequisite() = make("yy", 1).id();
	*batch.add_events() = e;
	*batch.add_events() = make("yy", 1);
	store->write_facts("tenant", batch);
	auto input = store->load("tenant", job, 2, 8192);
	EXPECT_TRUE(input.truncated());
	EXPECT_TRUE(input.targeted_slice());
	ASSERT_EQ(input.events_size(), 2);
	EXPECT_NE(input.events(0).id().source_instance(), "noise");
	EXPECT_NE(input.events(1).id().source_instance(), "noise");
}
TEST_F(WindowStorage, ResolvesLifecycleOutsideWindowForMatchingIdentityOnly) {
	auto e = make("zz", 1);
	auto* r = e.add_resources();
	r->set_kind("lock");
	r->set_scope("node");
	r->set_generation(3);
	r->set_opaque_id("l");
	auto anchor = make("lifetime", 1, -50);
	*anchor.mutable_lifecycle()->mutable_resource() = *r;
	anchor.mutable_lifecycle()->set_action(v1::ResourceLifecycle::CREATE);
	*batch.add_events() = anchor;
	*batch.add_events() = e;
	store->write_facts("tenant", batch);
	auto input = store->load("tenant", job, 10, 8192);
	ASSERT_EQ(input.events_size(), 1);
	ASSERT_EQ(input.lifecycle_context_size(), 1);
	EXPECT_EQ(input.lifecycle_context(0).id().source_instance(), "lifetime");
}
TEST_F(WindowStorage, RoutesOnlyTheCapabilitiesOfTheRequestedInterval) {
	store->submit("tenant", job.id, job.request);
	auto other = make("other", 1, 30000000);
	other.set_contract_revision(1);
	*batch.add_events() = other;
	*batch.add_events() = make("zz", 1);
	store->write_facts("tenant", batch);
	settings.worker_contract_revision = 0;
	settings.auto_migrate = false;
	settings.worker_payloads = {"execution"};
	storage::clickhouse::Store compatible(settings);
	EXPECT_EQ(compatible.pending("tenant", 4).size(), 1u);
	settings.worker_payloads = {"wait"};
	storage::clickhouse::Store restricted(settings);
	EXPECT_TRUE(restricted.pending("tenant", 4).empty());
	settings.worker_payloads = {"nonexistent"};
	EXPECT_THROW(settings.validate(), Error);
}

TEST_F(WindowStorage, ContinuousSnapshotIgnoresUnrelatedArrivalsAndWakesForLateEvidence) {
	publish_pair(2);
	std::this_thread::sleep_for(110ms);
	*batch.add_events() = make("zz", 3, 20000000);
	flush(2);
	EXPECT_TRUE(store->pending("t", 4).empty());
	*batch.add_events() = make("later", 1, 20);
	flush(3);
	auto pending = store->pending("t", 4);
	ASSERT_EQ(pending.size(), 1u);
	EXPECT_EQ(pending[0].revision, 2u);
}

TEST_F(WindowStorage, MissingSequenceIsRecheckedForOutOfWindowEvidence) {
	publish_pair(3);
	std::this_thread::sleep_for(110ms);
	*batch.add_events() = make("zz", 2, 20000000);
	flush(2);
	EXPECT_EQ(store->pending("t", 4).size(), 1u);
}

TEST_F(WindowStorage, PriorLifecycleWakesContinuousSnapshot) {
	publish_pair(2);
	std::this_thread::sleep_for(110ms);
	*batch.add_events() = make("life", 1, -10);
	auto* lifetime = batch.mutable_events(0)->mutable_lifecycle();
	lifetime->set_action(v1::ResourceLifecycle::DESTROY);
	lifetime->mutable_resource()->set_kind("gpu");
	lifetime->mutable_resource()->set_opaque_id("gpu0");
	lifetime->mutable_resource()->set_scope("node");
	lifetime->mutable_resource()->set_generation(1);
	flush(4);
	EXPECT_EQ(store->pending("t", 4).size(), 1u);
}

TEST_F(WindowStorage, WorkerRoutingIncludesOutOfWindowSequenceAndLifecycle) {
	store->submit("tenant", job.id, job.request);
	auto target = make("zz", 1);
	auto& gpu = *target.add_resources();
	gpu.set_kind("gpu");
	gpu.set_opaque_id("registered");
	gpu.set_generation(1);
	gpu.set_scope("node");
	auto prior = make("owner", 1, -10);
	*prior.mutable_lifecycle()->mutable_resource() = gpu;
	prior.mutable_lifecycle()->set_action(v1::ResourceLifecycle::CREATE);
	auto hole = make("zz", 2, 30000000);
	hole.set_contract_revision(1);
	for (const auto& row : {target, prior, hole, make("zz", 3)})
		*batch.add_events() = row;
	store->write_facts("tenant", batch);
	settings.auto_migrate = false;
	settings.worker_payloads = {"execution"};
	storage::clickhouse::Store no_lifecycle(settings);
	EXPECT_TRUE(no_lifecycle.pending("tenant", 4).empty());
	settings.worker_payloads.clear();
	settings.worker_contract_revision = 0;
	storage::clickhouse::Store no_sequence(settings);
	EXPECT_TRUE(no_sequence.pending("tenant", 4).empty());
	EXPECT_EQ(store->pending("tenant", 4).size(), 1u);
}

TEST_F(WindowStorage, HistoricalConclusionSurvivesOnlyExpiredInput) {
	store->submit("tenant", job.id, job.request);
	*batch.add_events() = make("zz", 1);
	store->write_facts("tenant", batch);
	auto input = store->load("tenant", job, 10, 8192);
	causality::pin_solver_policy(input, {});
	input.clear_revision();
	causality::seal_snapshot(input, job.input_cutoff);
	auto data = input.SerializeAsString(), hash = sha256_hex(data);
	input.set_revision(job.revision);
	auto out = causality::solve(input);
	*out.mutable_manifest() = input.manifest();
	out.set_snapshot_ref(hash);
	out.set_snapshot_expires_at_ns(unix_nano(now()) - 1);
	EXPECT_THROW(store->publish("tenant", job, out, hash), Error);
	store->save_artifact("tenant", job.id, job.revision, job.input_cutoff, causality::ArtifactKind::input,
	                     {hash, data});
	store->publish("tenant", job, out, hash);
	store->execute("TRUNCATE TABLE " + storage::clickhouse::quote_ident(db) + ".causality_artifacts_v1");
	auto report = store->diagnosis("tenant", job.id, 1);
	ASSERT_TRUE(report);
	EXPECT_EQ(report->snapshot_ref(), hash);
	EXPECT_FALSE(store->snapshot("tenant", job.id, 1, 10, 8192));
}

TEST_F(WindowStorage, PinnedRequirementsSurviveFactExpiryAndPublicationChecksEveryComponent) {
	store->submit("tenant", job.id, job.request);
	auto e = make("zz", 1);
	e.set_contract_revision(1);
	*batch.add_events() = e;
	store->write_facts("tenant", batch);
	auto input = store->load("tenant", job, 10, 8192);
	causality::pin_solver_policy(input, {});
	input.clear_revision();
	causality::seal_snapshot(input, job.input_cutoff);
	auto data = input.SerializeAsString();
	auto hash = sha256_hex(data);
	input.set_revision(job.revision);
	auto out = causality::solve(input);
	*out.mutable_manifest() = input.manifest();
	out.set_snapshot_ref(hash);
	auto& plan = *out.add_probe_plans();
	plan.set_host("node");
	plan.add_sources("sched");
	plan.set_ttl_seconds(30);
	v1::PlanRequest poll;
	poll.set_host_id("node");
	poll.set_job_id(job.request.job_id());
	EXPECT_THROW(store->publish("tenant", job, out, hash), Error);
	store->save_artifact("tenant", job.id, job.revision, job.input_cutoff, causality::ArtifactKind::input,
	                     {hash, data});
	auto table = storage::clickhouse::quote_ident(db);
	store->execute("TRUNCATE TABLE " + table + ".causality_events_v1");
	settings.worker_contract_revision = 0;
	settings.auto_migrate = false;
	storage::clickhouse::Store legacy(settings);
	EXPECT_TRUE(legacy.pending("tenant", 8).empty());
	EXPECT_EQ(store->pending("tenant", 8).size(), 1u);
	settings.worker_contract_revision = 1;
	settings.worker_payloads = {"wait"};
	storage::clickhouse::Store restricted(settings);
	EXPECT_TRUE(restricted.pending("tenant", 8).empty());
	store->publish("tenant", job, out, hash);
	ASSERT_TRUE(store->probe_plan("tenant", poll).has_plan());
	ASSERT_EQ(store->diagnosis("tenant", job.id, 1)->graph_revision(), 1u);
	store->execute("ALTER TABLE " + table +
	               ".causality_coverage_v1 UPDATE accepted_events=99 WHERE revision=1 SETTINGS mutations_sync=1");
	EXPECT_THROW(store->diagnosis("tenant", job.id, 1), Error);
	EXPECT_THROW(store->snapshot("tenant", job.id, 1, 10, 8192), Error);
	EXPECT_THROW(store->probe_plan("tenant", poll), Error);
	store->execute("ALTER TABLE " + table + ".causality_coverage_v1 UPDATE accepted_events=" +
	               std::to_string(out.coverage().accepted_events()) +
	               " WHERE revision=1 SETTINGS mutations_sync=1");
	ASSERT_EQ(store->diagnosis("tenant", job.id, 1)->graph_revision(), 1u);
	store->execute("INSERT INTO " + table +
	               ".causality_edges_v1 (tenant, diagnosis_id, revision, rule) VALUES ('tenant', '" + job.id +
	               "', 1, 'unexpected')");
	EXPECT_THROW(store->diagnosis("tenant", job.id, 1), Error);
	store->execute("TRUNCATE TABLE " + table + ".causality_edges_v1");
	ASSERT_EQ(store->diagnosis("tenant", job.id, 1)->graph_revision(), 1u);
	store->execute("ALTER TABLE " + table +
	               ".causality_diagnoses_v1 UPDATE publication='' WHERE kind=2 SETTINGS mutations_sync=1");
	EXPECT_THROW(store->diagnosis("tenant", job.id, 1), Error);
	store->execute("ALTER TABLE " + table +
	               ".causality_diagnoses_v1 UPDATE publication='broken' WHERE kind=2 SETTINGS mutations_sync=1");
	EXPECT_THROW(store->diagnosis("tenant", job.id, 1), Error);
}

TEST_F(WindowStorage, SnapshotSurvivesRawRetentionAndRetryBecomesVisible) {
	store->submit("tenant", job.id, job.request);
	store->fail_job("tenant", job, "storage", unix_nano(now()) + 10000000000LL);
	auto report = store->diagnosis("tenant", job.id, {});
	ASSERT_TRUE(report);
	EXPECT_EQ(report->status(), "RETRYING");
	EXPECT_EQ(report->attempt(), 1);
	EXPECT_TRUE(store->pending("tenant", 8).empty());
	*batch.add_events() = make("zz", 1);
	store->write_facts("tenant", batch);
	auto input = store->load("tenant", job, 10, 8192);
	auto out = causality::solve(input);
	input.clear_revision();
	auto data = input.SerializeAsString();
	auto hash = sha256_hex(data);
	store->save_artifact("tenant", job.id, job.revision, job.input_cutoff, causality::ArtifactKind::input,
	                     {hash, data});
	store->publish("tenant", job, out, hash);
	store->execute("TRUNCATE TABLE " + storage::clickhouse::quote_ident(db) + ".causality_events_v1");
	auto pinned = store->snapshot("tenant", job.id, 1, 10, 8192);
	ASSERT_TRUE(pinned);
	EXPECT_EQ(pinned->events_size(), 1);
	EXPECT_FALSE(store->snapshot("other", job.id, 1, 10, 8192));
	EXPECT_FALSE(store->snapshot("tenant", job.id, 1, 10, 1));
}
TEST_F(WindowStorage, FollowupsAndRetryExhaustionAreScoped) {
	auto cmd = job.request;
	cmd.set_parent_id(std::string(64, 'f'));
	cmd.set_round(1);
	store->submit("tenant", job.id, cmd);
	auto follow = store->followups("tenant", cmd.parent_id());
	ASSERT_EQ(follow.size(), 1);
	EXPECT_TRUE(store->followups("else", cmd.parent_id()).empty());
	EXPECT_EQ(follow.front().id, job.id);
	job.request = cmd;
	store->fail_job("tenant", job, "timeout", 0);
	EXPECT_TRUE(store->pending("tenant", 8).empty());
	EXPECT_EQ(store->diagnosis("tenant", job.id, {})->status(), "FAILED");
}
TEST_F(WindowStorage, ConcurrentIdempotencyKeyHasOneWinner) {
	auto second = job.request;
	second.set_begin_ns(epoch - 5);
	std::atomic<int> ok = 0, conflict = 0;
	auto run = [&](v1::DiagnosisRequest req) {
		try {
			store->submit("tenant", job.id, req);
			++ok;
		} catch (const causality::RequestConflict&) {
			++conflict;
		}
	};
	{
		std::jthread a(run, job.request), b(run, second);
	}
	EXPECT_EQ(ok.load(), 1);
	EXPECT_EQ(conflict.load(), 1);
	EXPECT_TRUE(store->diagnosis("tenant", job.id, {}).has_value());
}
}  // namespace
}  // namespace etrace
