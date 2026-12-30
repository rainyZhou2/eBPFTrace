#include <gtest/gtest.h>
#include <atomic>
#include <condition_variable>
#include <map>
#include <mutex>
#include <nlohmann/json.hpp>
#include <set>
#include <sstream>
#include <thread>
#include "app/causality.h"
#include "app/graph_worker.h"
#include "causality/manifest.h"
#include "causality/solver_policy.h"
#include "causality/v1/shadow.pb.h"
#include "graph_worker/batch.h"
#include "graph_worker/device_inventory.h"
#include "graph_worker/heartbeat.h"
#include "graph_worker/shadow.h"
#include "graph_worker/shard_work.h"
#include "graph_worker/worker.h"
#include "platform/digest.h"
#include "platform/sync.h"
#include "testutil.h"
namespace etrace {
namespace {
namespace v1 = causality::v1;
using namespace causality;

TEST(WorkerBatch, BoundsParallelWorkAndOwnsIndependentSolvers) {
	WorkerBatch batch(2);
	std::vector<Job> jobs(8);
	for (size_t i = 0; i < jobs.size(); ++i)
		jobs[i].id = std::to_string(i);
	std::set<const IncrementalSolver*> solvers;
	std::mutex mutex;
	std::condition_variable cv;
	size_t started = 0, active = 0, peak = 0;
	auto confirmed = batch.run({}, jobs, [&](Job& job, IncrementalSolver& solver) {
		std::unique_lock lock(mutex);
		solvers.insert(&solver);
		++started;
		peak = std::max(peak, ++active);
		cv.notify_all();
		EXPECT_TRUE(cv.wait_for(lock, 2s, [&] { return started >= 2; }));
		--active;
		++job.attempts;
		return job.id != "3";
	});
	EXPECT_EQ(confirmed, 7u);
	EXPECT_EQ(peak, 2u);
	EXPECT_EQ(solvers.size(), 2u);
	for (const auto& job : jobs)
		EXPECT_EQ(job.attempts, 1u);
}

TEST(WorkerBatch, RejectsDuplicateJobsAndDrainsBeforeReturning) {
	EXPECT_THROW(WorkerBatch(0), Error);
	EXPECT_THROW(WorkerBatch(5), Error);
	WorkerBatch batch(2);
	std::vector<Job> jobs(10);
	std::stop_source stop;
	std::atomic<size_t> started = 0;
	auto task = [&](Job&, IncrementalSolver&) {
		++started;
		stop.request_stop();
		return true;
	};
	EXPECT_THROW(batch.run(stop.get_token(), jobs, task), Error);
	EXPECT_EQ(started.load(), 0u);
	for (size_t i = 0; i < jobs.size(); ++i)
		jobs[i].id = std::to_string(i);
	EXPECT_THROW(batch.run({}, jobs, [](Job&, IncrementalSolver&) -> bool { throw Error("failure"); }), Error);
	auto confirmed = batch.run(stop.get_token(), jobs, task);
	EXPECT_GE(confirmed, 1u);
	EXPECT_LE(confirmed, 2u);
	EXPECT_EQ(confirmed, started.load());
	EXPECT_EQ(batch.run(stop.get_token(), jobs, task), 0u);
}

TEST(WorkerBatch, DefaultsToRepositoryOrder) {
	WorkerBatch batch(1);
	std::vector<Job> windows;
	for (const auto& name : {"a", "a", "a", "b", "c", "b"}) {
		auto& job = windows.emplace_back();
		job.id = std::to_string(windows.size());
		job.request.set_job_id(name);
	}
	std::string dispatch;
	EXPECT_EQ(batch.run({}, windows,
	                    [&](Job& job, IncrementalSolver&) {
		                    dispatch += job.id;
		                    return true;
	                    }),
	          windows.size());
	EXPECT_EQ(dispatch, "123456");
}

TEST(WorkerBatch, ValidatesIndependentWeightedDispatchLimits) {
	const std::string base = R"(
tenant: tenant
storage:
  driver: clickhouse
  options: {addrs: ["localhost:9000"], causality_enabled: true}
cost_scheduling:
  enabled: true
  read_bytes_per_unit: 1048576
  cpu_us_per_unit: 5000
)";
	EXPECT_NO_THROW(config::parse<app::graph_worker::Config>(base + "  weights: [{job: a, weight: 3}]\n"));
	EXPECT_THROW(config::parse<app::graph_worker::Config>(base + "  weights: [{job: a, weight: 65}]\n"), Error);
	EXPECT_THROW(config::parse<app::graph_worker::Config>(base + "  weights: [{job: a, weight: 0}]\n"), Error);
	EXPECT_THROW(config::parse<app::graph_worker::Config>(
	                     base + "  weights: [{job: a, weight: 1}, {job: a, weight: 2}]\n"),
	             Error);
	EXPECT_THROW(config::parse<app::graph_worker::Config>(base + "  capacity: 1\n"), Error);
}

TEST(WorkerBatch, ChargesActualWindowReadsAcrossRetriesAndBoundsTheQueue) {
	CostScheduling options{.enabled = true,
	                       .capacity = 6,
	                       .read_bytes_per_unit = 10,
	                       .cpu_us_per_unit = 1000000,
	                       .weights = {{"a", 2}}};
	WorkerBatch batch(1, options);
	std::vector<Job> windows(6);
	for (size_t i = 0; i < windows.size(); ++i) {
		windows[i].id = std::to_string(i);
		windows[i].request.set_job_id(i < 3 ? "a" : "b");
	}
	std::string order;
	const auto task = [&](Job& job, IncrementalSolver&) {
		order += job.id;
		if (!job.window_reads)
			throw Error("missing accounting scope");
		auto slice = job;
		++slice.window_reads->queries;
		slice.window_reads->bytes += job.id == "1" ? 100 : 10;
		return job.id != "1";
	};
	EXPECT_EQ(batch.run({}, windows, task), 5u);
	EXPECT_EQ(order, "031452");
	EXPECT_EQ(batch.usage().read_bytes, 150u);
	EXPECT_EQ(batch.usage().missing_reads, 0u);
	EXPECT_EQ(batch.usage().missing_cpu, 0u);
	for (auto& job : windows)
		EXPECT_FALSE(job.window_reads);
	order.clear();
	batch.run({}, windows, task);
	EXPECT_EQ(order, "345012");
	windows.emplace_back();
	EXPECT_THROW(batch.run({}, windows, task), Error);
	EXPECT_EQ(order, "345012");
}

TEST(WorkerBatch, PreservesMissingAndSaturatedReadMeasurements) {
	WorkerBatch batch(1, {.enabled = true});
	std::vector<Job> windows(3);
	for (size_t i = 0; i < windows.size(); ++i) {
		windows[i].id = std::to_string(i);
		windows[i].request.set_job_id("job");
	}
	batch.run({}, windows, [](Job& job, IncrementalSolver&) {
		if (job.id != "2") {
			job.window_reads->queries = 1;
			job.window_reads->bytes = UINT64_MAX;
		}
		return true;
	});
	EXPECT_EQ(batch.usage().read_bytes, UINT64_MAX);
	EXPECT_EQ(batch.usage().missing_reads, 1u);
	EXPECT_GT(batch.usage().saturated, 0u);
}

TEST(WorkerBatch, ConcurrentReservationsReleaseOnThrowAndCancellation) {
	WorkerBatch batch(2, {.enabled = true});
	std::vector<Job> jobs(8);
	for (size_t i = 0; i < jobs.size(); ++i) {
		jobs[i].id = std::to_string(i);
		jobs[i].request.set_job_id(i < 4 ? "a" : "b");
	}
	std::stop_source stop;
	std::mutex lock;
	std::condition_variable ready;
	std::set<std::string> executing;
	auto run = [&](Job& job, IncrementalSolver&) -> bool {
		job.window_reads->queries = 1;
		job.window_reads->bytes = 500;
		std::unique_lock guard(lock);
		executing.emplace(job.request.job_id());
		ready.notify_all();
		EXPECT_TRUE(ready.wait_for(guard, 3s, [&] { return executing.size() == 2; }));
		stop.request_stop();
		throw Error("window unavailable");
	};
	EXPECT_THROW(batch.run(stop.get_token(), jobs, run), Error);
	EXPECT_EQ(batch.usage().read_bytes, 1000u);
	for (const auto& job : jobs)
		EXPECT_FALSE(job.window_reads);
}

class PublicationLease final : public LeaseCoordinator {
public:
	Publication committed;
	int commits = 0;
	std::atomic<bool> held = true;
	bool lose_after_commit = false;
	bool throw_after_commit = false;
	std::optional<Lease> acquire(std::string_view key, std::string_view holder, Duration ttl) override {
		return Lease{std::string(key), std::string(holder), 1, std::chrono::steady_clock::now() + ttl,
		             committed};
	}
	bool renew(const Lease&, Duration) override { return held; }
	bool valid(const Lease&) const override { return held; }
	void release(const Lease&) override {}
	bool commit(const Lease&, const Publication& next) override {
		++commits;
		if (committed.revision == next.revision && committed.digest != next.digest)
			return false;
		committed = next;
		if (throw_after_commit)
			throw Error("publication CAS reply lost");
		if (lose_after_commit)
			held = false;
		return true;
	}
};

class WorkerRenewal : public ::testing::Test, public Repository {
protected:
	Job job;
	v1::WindowInput input;
	PublicationLease lease;
	std::stop_source stop;
	std::vector<Artifact> saved, staged;
	bool stage_results = false;
	std::string inventory_dir;
	PartitionOptions partition_options;
	std::map<std::string, Artifact> shards;
	bool fail_shard = false;
	std::optional<v1::Diagnosis> visible, parent;
	bool polled = false, canceled = false;
	int loads = 0, writes = 0;
	int64_t retry_at = -1;
	std::string failure;
	double successes = 0;
	double backlog_polls = 0;
	int more_batches = 0;
	enum class Fault { none, cancel, lost_reply, hidden, conflict, lose_after_save };
	Fault fault = Fault::none;

	void SetUp() override {
		job.id = std::string(64, 'a');
		job.revision = 1;
		job.request.set_job_id("job");
		job.request.set_begin_ns(1);
		job.request.set_end_ns(100);
		job.request.mutable_target()->set_source_instance("host");
		job.request.mutable_target()->set_sequence(1);
		job.input_cutoff = unix_nano(now());
		input.set_tenant("tenant");
		input.set_job_id("job");
		input.set_begin_ns(1);
		input.set_end_ns(100);
		*input.mutable_target() = job.request.target();
	}
	void attempt(Fault mode = Fault::none, size_t batch_limit = 8, ShadowInbox* shadow = nullptr) {
		fault = mode;
		stop = {};
		polled = false;
		failure.clear();
		retry_at = -1;
		telemetry::Registry metrics(false);
		WorkerOptions options{
		        .batch_limit = batch_limit, .max_attempts = 2, .registry = &metrics, .shadow = shadow};
		options.stage_results = stage_results;
		options.device_inventory_dir = inventory_dir;
		options.partition = partition_options;
		run_worker(stop.get_token(), *this, lease, "tenant", 1ms, {}, options, log::Logger::discard());
		successes = metrics.counter("etrace_worker_publications_total").Value();
		backlog_polls = metrics.counter("etrace_worker_backlog_polls_total").Value();
	}
	std::vector<Job> pending(std::string_view, size_t) override {
		if (polled && more_batches > 0) {
			--more_batches;
			++job.id.back();
			lease.committed = {};
			visible.reset();
			return {job};
		}
		if (polled) {
			stop.request_stop();
			return {};
		}
		polled = true;
		return {job};
	}
	v1::WindowInput load(std::string_view, const Job& requested, size_t, size_t) override {
		++loads;
		input.set_revision(requested.revision);
		return input;
	}
	void save_artifact(std::string_view, std::string_view, uint64_t, int64_t, ArtifactKind kind,
	                   const Artifact& item) override {
		if (kind == ArtifactKind::plan || kind == ArtifactKind::shard_result ||
		    kind == ArtifactKind::shard_input) {
			if (kind == ArtifactKind::shard_result && fail_shard)
				throw Error("unavailable result storage");
			shards[item.digest] = item;
			return;
		}
		if (kind == ArtifactKind::publication) {
			staged = {item};
			return;
		}
		saved = {item};
		if (fault == Fault::lose_after_save)
			lease.held = false;
	}
	std::vector<Artifact> artifacts(std::string_view, std::string_view id, uint64_t revision, int64_t cutoff,
	                                ArtifactKind kind, size_t) override {
		if (kind == ArtifactKind::plan || kind == ArtifactKind::shard_result ||
		    kind == ArtifactKind::shard_input) {
			auto it = shards.find(std::string(id));
			if (it == shards.end())
				return {};
			return {it->second};
		}
		if (kind == ArtifactKind::publication)
			return staged;
		EXPECT_EQ(revision, lease.committed.revision);
		EXPECT_EQ(cutoff, lease.committed.cutoff);
		return saved;
	}
	std::optional<v1::Diagnosis> diagnosis(std::string_view tenant, std::string_view id,
	                                       std::optional<uint64_t> revision) override {
		EXPECT_EQ(tenant, "tenant");
		if (parent && id == job.request.parent_id() && revision == 1)
			return parent;
		EXPECT_EQ(id, job.id);
		EXPECT_EQ(revision, job.revision);
		if (canceled) {
			v1::Diagnosis result;
			result.set_status("CANCELLED");
			return result;
		}
		return visible;
	}
	void publish(std::string_view, const Job&, const v1::Diagnosis& result, std::string_view) override {
		++writes;
		if (fault == Fault::cancel) {
			canceled = true;
			return;
		}
		if (fault == Fault::hidden)
			return;
		visible = result;
		if (fault == Fault::conflict)
			visible->set_job_id("wrong");
		if (fault == Fault::lost_reply)
			throw Error("lost publication acknowledgement");
	}
	bool cancelled(std::string_view, std::string_view) override { return canceled; }
	void fail_job(std::string_view, const Job&, std::string_view reason, int64_t retry) override {
		failure = reason;
		retry_at = retry;
	}
	void write_facts(std::string_view, const v1::FactBatch&) override { FAIL(); }
	void submit(std::string_view, std::string_view, const v1::DiagnosisRequest&) override { FAIL(); }
	bool cancel(std::string_view, std::string_view) override { throw Error("unexpected cancel"); }
	std::vector<Followup> followups(std::string_view, std::string_view, std::string_view) override { return {}; }
	std::vector<v1::Event> capabilities(std::string_view, std::string_view, std::string_view) override {
		return {};
	}
	v1::PlanAssignment probe_plan(std::string_view, const v1::PlanRequest&) override { return {}; }
};

TEST(WorkerLease, LocalRetryPinsInputAndRejectsExpiredHolder) {
	LocalLeaseCoordinator coord;
	auto first = coord.acquire("job", "a", 30s);
	ASSERT_TRUE(first);
	const Publication record{1, 123, std::string(64, 'a')};
	ASSERT_TRUE(coord.commit(*first, record));
	coord.release(*first);
	auto retry = coord.acquire("job", "b", 30s);
	ASSERT_TRUE(retry);
	EXPECT_EQ(retry->committed.digest, record.digest);
	EXPECT_EQ(retry->committed.cutoff, record.cutoff);
	EXPECT_FALSE(coord.commit(*first, record));
	EXPECT_FALSE(coord.commit(*retry, {1, 124, record.digest}));
	EXPECT_FALSE(coord.commit(*retry, {1, 123, std::string(64, 'b')}));
	EXPECT_TRUE(coord.commit(*retry, record));
	coord.release(*retry);
}

TEST(WorkerInventory, PinsOnlyAuthorizedOverlappingFramesAtTheRequestCutoff) {
	testing::TempDir journal;
	v1::DiagnosisRequest request;
	request.set_job_id("job");
	request.set_begin_ns(40);
	request.set_end_ns(90);
	const auto name = journal.path() + "/" + sha256_hex(std::string("tenant") + char(0) + "job") + ".json";
	const auto frame =
	        R"({"tenant":"tenant","job":"job","version":1,"frames":[{"begin":10,"end":100,"published_ns":101,"epoch":2,"sources":[{"host":"node","job":"job","device":"gpu","source":"stream","attestor":"owners-)" +
	        std::string(64, 'a') + "." + std::string(64, 'b') +
	        R"(","generation":1,"epoch":2,"contexts":[22],"sharing":"mps","heartbeat_ttl_ns":50,"owner_begin_ns":20,"owner_end_ns":80}]}]})";
	testing::write_file(name, frame);
	std::filesystem::permissions(name, std::filesystem::perms::owner_read | std::filesystem::perms::owner_write);
	EXPECT_TRUE(inventory_at(journal.path(), "tenant", request, 100, {}).empty());
	auto owners = inventory_at(journal.path(), "tenant", request, 101, {});
	ASSERT_EQ(owners.size(), 1u);
	EXPECT_EQ(owners.front().owner_end_ns, 80u);
	EXPECT_THROW(inventory_at(journal.path(), "tenant", request, 101, owners), Error);
	EXPECT_TRUE(inventory_at(journal.path(), "other", request, 101, {}).empty());
	request.set_begin_ns(80);
	EXPECT_TRUE(inventory_at(journal.path(), "tenant", request, 101, {}).empty());
	std::filesystem::permissions(name, std::filesystem::perms::group_read, std::filesystem::perm_options::add);
	EXPECT_THROW(inventory_at(journal.path(), "tenant", request, 101, {}), Error);
}

TEST_F(WorkerRenewal, PagedOwnersArePinnedAtCutoffAndLatePagesChangeOnlyNewRevisions) {
	testing::TempDir journal;
	inventory_dir = journal.path();
	const auto name = inventory_dir + "/" + sha256_hex(std::string("tenant") + char(0) + "job") + ".json";
	nlohmann::json document{{"tenant", "tenant"}, {"job", "job"}, {"version", 1}};
	for (int i = 0; i < 1024; ++i) {
		const auto id = std::to_string(i);
		nlohmann::json row{{"host", "node-" + std::to_string(i / 8)},
		                   {"job", "job"},
		                   {"device", "gpu-" + id},
		                   {"source", "stream-" + id},
		                   {"attestor", "owners-" + sha256_hex(id) + "." + sha256_hex("owner-" + id)},
		                   {"generation", 1},
		                   {"epoch", 2},
		                   {"contexts", {22}},
		                   {"sharing", "mps"},
		                   {"heartbeat_ttl_ns", 50},
		                   {"owner_begin_ns", 20},
		                   {"owner_end_ns", 80}};
		document["frames"].push_back({{"begin", 10},
		                              {"end", 100},
		                              {"published_ns", job.input_cutoff + (i >= 257)},
		                              {"epoch", 2},
		                              {"sources", {row}}});
	}
	testing::write_file(name, document.dump());
	std::filesystem::permissions(name, std::filesystem::perms::owner_read | std::filesystem::perms::owner_write);
	attempt();
	ASSERT_EQ(writes, 0);
	ASSERT_EQ(failure, "device_registry_limit");
	const auto config = config::parse<app::graph_worker::Config>(R"(
tenant: tenant
storage:
  driver: clickhouse
  options: {addrs: ["localhost:9000"], causality_enabled: true}
partition_device_pages: true
)");
	partition_options = config.partition;
	attempt();
	ASSERT_EQ(writes, 1) << failure;
	ASSERT_EQ(saved.size(), 1u);
	v1::WindowInput prior;
	ASSERT_TRUE(prior.ParseFromString(saved.front().data));
	ASSERT_EQ(prior.solver_policy().devices_size(), 257);
	job.previous_input_hash = saved.front().digest;
	job.previous_snapshot_cutoff = job.input_cutoff++;
	job.revision++;
	visible.reset();
	attempt();
	ASSERT_EQ(writes, 2) << failure;
	ASSERT_EQ(saved.size(), 1u);
	v1::WindowInput latest;
	ASSERT_TRUE(latest.ParseFromString(saved.front().data));
	ASSERT_EQ(latest.solver_policy().devices_size(), 1024);
	EXPECT_NE(prior.manifest().policy_digest(), latest.manifest().policy_digest());
	SolveBudget replay;
	ASSERT_TRUE(restore_solver_policy(prior, replay));
	EXPECT_EQ(replay.device_sources.size(), 257u);
	ASSERT_TRUE(restore_solver_policy(latest, replay));
	EXPECT_EQ(replay.device_sources.size(), 1024u);
	document["frames"][1023]["sources"][0]["source"] = document["frames"][0]["sources"][0]["attestor"];
	testing::write_file(name, document.dump());
	job.revision++;
	visible.reset();
	attempt();
	EXPECT_EQ(writes, 2);
	EXPECT_EQ(failure, "device_registry_conflict");
}

TEST_F(WorkerRenewal, ShadowOnlyReceivesConfirmedSealedRevisions) {
	testing::TempDir inbox;
	telemetry::Registry registry(false);
	{
		ShadowInbox shadow(inbox.path(), registry);
		attempt(Fault::none, 8, &shadow);
	}
	ASSERT_EQ(successes, 1);
	size_t count = 0;
	for (auto& entry : std::filesystem::directory_iterator(inbox.path())) {
		auto bytes = testing::read_file(entry.path().string());
		ASSERT_EQ(entry.path().filename(), sha256_hex(bytes) + ".pb");
		v1::WindowInput restored;
		ASSERT_TRUE(restored.ParseFromString(bytes));
		EXPECT_EQ(restored.revision(), job.revision);
		EXPECT_TRUE(verify_manifest(restored));
		++count;
	}
	EXPECT_EQ(count, 1u);
}

TEST_F(WorkerRenewal, ImpactReplayPreservesResourceAndRejectsChangedCutoff) {
	testing::TempDir inbox;
	telemetry::Registry registry(false);
	input.clear_target();
	job.request.clear_target();
	auto& filter = *job.request.mutable_impact();
	filter.set_input_cutoff_ns(job.input_cutoff);
	auto& resource = *filter.mutable_resource();
	resource.set_kind("nvme");
	resource.set_scope("host");
	resource.set_generation(3);
	resource.set_opaque_id("d");
	{
		ShadowInbox shadow(inbox.path(), registry);
		attempt(Fault::none, 8, &shadow);
	}
	ASSERT_EQ(successes, 1);
	size_t count = 0;
	for (const auto& entry : std::filesystem::directory_iterator(inbox.path())) {
		auto path = entry.path().string();
		auto bytes = testing::read_file(path);
		ASSERT_EQ(entry.path().filename(), sha256_hex(bytes) + ".impact.pb");
		v1::ImpactReplay replay;
		ASSERT_TRUE(replay.ParseFromString(bytes));
		ASSERT_EQ(replay.filter().SerializeAsString(), filter.SerializeAsString());
		EXPECT_TRUE(verify_manifest(replay.window()));
		std::ostringstream output, errors;
		const std::vector<std::string> args{"--impact", "--input", path};
		EXPECT_EQ(app::causality_cli::replay(args, output, errors), 0) << errors.str();
		EXPECT_NE(output.str().find("nvme"), std::string::npos);
		replay.mutable_filter()->set_input_cutoff_ns(job.input_cutoff + 1);
		testing::write_file(path, replay.SerializeAsString());
		EXPECT_EQ(app::causality_cli::replay(args, output, errors), 1);
		++count;
	}
	EXPECT_EQ(count, 1u);
}

TEST_F(WorkerRenewal, ShadowRejectsSharedDirectoryAndUnconfirmedReports) {
	testing::TempDir inbox;
	telemetry::Registry registry(false);
	{
		ShadowInbox shadow(inbox.path(), registry);
		attempt(Fault::cancel, 8, &shadow);
	}
	EXPECT_TRUE(std::filesystem::is_empty(inbox.path()));
	std::filesystem::permissions(inbox.path(), std::filesystem::perms::group_read,
	                             std::filesystem::perm_options::add);
	EXPECT_THROW(ShadowInbox(inbox.path(), registry), Error);
}

TEST_F(WorkerRenewal, BoundedPollingOnlyDrainsConfirmedBacklogs) {
	more_batches = 3;
	attempt(Fault::none, 2);
	EXPECT_EQ(successes, 4);
	EXPECT_EQ(backlog_polls, 3);
	visible.reset();
	lease.committed = {};
	attempt(Fault::none, 8);
	EXPECT_EQ(successes, 1);
	EXPECT_EQ(backlog_polls, 0);
	visible.reset();
	lease.committed = {};
	attempt(Fault::hidden, 2);
	EXPECT_EQ(successes, 0);
	EXPECT_EQ(backlog_polls, 0);
}

TEST_F(WorkerRenewal, StalePollCannotBypassRetryOrTerminalFailure) {
	visible.emplace();
	visible->set_status("RETRYING");
	visible->set_attempt(1);
	visible->set_retry_after_ns(unix_nano(now() + 30s));
	attempt();
	EXPECT_EQ(writes, 0);
	EXPECT_EQ(lease.commits, 0);
	ASSERT_TRUE(visible);
	visible->set_status("FAILED");
	visible->set_retry_after_ns(0);
	attempt();
	EXPECT_EQ(writes, 0);
	EXPECT_TRUE(failure.empty());
}
TEST_F(WorkerRenewal, CancellationAfterLastFenceDoesNotCountAsPublished) {
	attempt(Fault::cancel);
	ASSERT_EQ(writes, 1);
	EXPECT_TRUE(canceled);
	EXPECT_FALSE(visible);
	EXPECT_EQ(successes, 0);
	EXPECT_TRUE(failure.empty());
}
TEST_F(WorkerRenewal, MatchesLostAcknowledgementAndSkipsVisibleReplay) {
	attempt(Fault::lost_reply);
	ASSERT_TRUE(visible);
	EXPECT_EQ(successes, 1);
	EXPECT_TRUE(failure.empty());
	attempt();
	EXPECT_EQ(writes, 1);
	EXPECT_EQ(successes, 0);
	EXPECT_TRUE(failure.empty());
}
TEST_F(WorkerRenewal, FollowupFreezesProgressAndStopsAfterTwoEmptyRounds) {
	job.request.set_parent_id(std::string(64, 'b'));
	job.request.set_parent_revision(1);
	job.request.set_round(2);
	parent.emplace();
	parent->set_tenant("tenant");
	parent->set_job_id("job");
	parent->set_round(1);
	parent->set_graph_revision(1);
	parent->set_status("PARTIAL");
	parent->set_unproductive_rounds(1);
	parent->add_unknown_reasons("unbound_workload_boundary");
	attempt(Fault::hidden);
	ASSERT_EQ(saved.size(), 1u);
	v1::WindowInput pinned;
	ASSERT_TRUE(pinned.ParseFromString(saved.front().data));
	EXPECT_TRUE(pinned.solver_policy().feedback_available());
	parent.reset();
	attempt();
	ASSERT_TRUE(visible);
	EXPECT_EQ(visible->unproductive_rounds(), 2u);
	EXPECT_TRUE(visible->probe_plans().empty());
}
TEST_F(WorkerRenewal, ShardTakeoverRequiresExactlyTheFrozenInputsAndAllOutputs) {
	LocalLeaseCoordinator coord;
	auto logger = log::Logger::discard();
	WorkerOptions opts;
	opts.partition = {2, 1, "west", 1, true};
	ShardWork primary(*this, coord, "tenant", job, opts, logger);
	const std::vector<DagNode> graph{{4, {}}, {2, {}}, {1, {0, 1}}};
	const std::vector<size_t> owners{1, 0, 0};
	const auto snapshot = sha256_hex("fixed");
	partition::Trial trial{2};
	ShardReceipt receipt;
	fail_shard = true;
	EXPECT_THROW(primary.evaluate(graph, 2, owners, {}, trial, snapshot, receipt), Error);
	ASSERT_TRUE(primary.discover().valid());
	ASSERT_TRUE(receipt.results.empty());
	fail_shard = false;
	WorkerOptions other = opts;
	other.worker_id = "next";
	auto newer = job;
	++newer.input_cutoff;
	ShardWork helper(*this, coord, "tenant", newer, other, logger);
	helper.assist({});
	EXPECT_EQ(shards.size(), 4u);
	newer.input_cutoff = helper.discover().cutoff;
	ShardReceipt actual;
	EXPECT_EQ(helper.evaluate(graph, 2, owners, {}, trial, snapshot, actual).duration, 5u);
	ASSERT_EQ(actual.results.size(), 2u);
	EXPECT_EQ(shards.size(), 5u);
	EXPECT_THROW(helper.evaluate(graph, 2, owners, {}, trial, sha256_hex("late"), receipt), PublicationError);
	auto committed = shards.extract(actual.results.front());
	ShardReceipt missing;
	EXPECT_THROW(helper.evaluate(graph, 2, owners, {}, trial, snapshot, missing), PublicationError);
	EXPECT_FALSE(shards.contains(actual.results.front()));
	committed.mapped().data += "!";
	shards.insert(std::move(committed));
	EXPECT_THROW(helper.evaluate(graph, 2, owners, {}, trial, snapshot, missing), InvalidSnapshot);
}

TEST_F(WorkerRenewal, ExactOutputSurvivesCommitLossAndRollBack) {
	stage_results = true;
	lease.lose_after_commit = true;
	attempt();
	ASSERT_EQ(staged.size(), 1u);
	ASSERT_EQ(writes, 0);
	EXPECT_EQ(lease.committed.root, staged.front().digest);
	stage_results = false;
	lease.lose_after_commit = false;
	lease.held = true;
	++job.input_cutoff;
	attempt();
	EXPECT_EQ(loads, 1);
	EXPECT_EQ(successes, 1);
	ASSERT_TRUE(visible);
	EXPECT_EQ(sha256_hex(visible->snapshot_ref() + visible->SerializeAsString()), lease.committed.digest);
}

TEST_F(WorkerRenewal, MissingOrCorruptOutputCannotProduceAReplacement) {
	stage_results = true;
	attempt(Fault::hidden);
	ASSERT_EQ(staged.size(), 1u);
	auto copy = staged;
	staged.clear();
	attempt();
	EXPECT_EQ(failure, "committed_output_unavailable");
	EXPECT_GT(retry_at, 0);
	staged = copy;
	staged[0].data += "!";
	attempt();
	EXPECT_EQ(failure, "committed_snapshot_invalid");
	EXPECT_EQ(writes, 1);
	EXPECT_EQ(lease.commits, 1);
}

TEST_F(WorkerRenewal, PinsSolverInputsAcrossTakeover) {
	attempt(Fault::hidden);
	ASSERT_EQ(saved.size(), 1u);
	v1::WindowInput pinned;
	ASSERT_TRUE(pinned.ParseFromString(saved.front().data));
	ASSERT_TRUE(pinned.has_solver_policy());
	ASSERT_TRUE(pinned.has_manifest());
	EXPECT_EQ(pinned.manifest().clock_digest().size(), 64u);
	EXPECT_EQ(pinned.manifest().policy_digest().size(), 64u);
	EXPECT_EQ(pinned.manifest().cutoff_ns(), job.input_cutoff);
	EXPECT_EQ(pinned.manifest().fact_count(), static_cast<uint64_t>(pinned.events_size()));
	EXPECT_EQ(pinned.solver_policy().max_edges(), SolveBudget{}.max_edges);
	EXPECT_FALSE(pinned.solver_policy().rule_version().empty());
	EXPECT_FALSE(pinned.solver_policy().algorithm_version().empty());
}

TEST_F(WorkerRenewal, IncompatiblePinnedSolverDefersWithoutFailingAnotherPool) {
	attempt(Fault::hidden);
	ASSERT_EQ(saved.size(), 1u);
	auto original = saved;
	v1::WindowInput pinned;
	ASSERT_TRUE(pinned.ParseFromString(saved.front().data));
	pinned.mutable_solver_policy()->set_algorithm_version("future-graph");
	seal_snapshot(pinned, job.input_cutoff);
	saved.front().data = pinned.SerializeAsString();
	saved.front().digest = sha256_hex(saved.front().data);
	attempt();
	EXPECT_TRUE(failure.empty());
	EXPECT_EQ(successes, 0);
	EXPECT_EQ(writes, 1);
	EXPECT_EQ(lease.commits, 1);
	saved = original;
	attempt();
	EXPECT_EQ(successes, 1);
}

TEST_F(WorkerRenewal, CommittedSnapshotMustArriveBeforeRecovery) {
	attempt(Fault::hidden);
	ASSERT_EQ(saved.size(), 1u);
	EXPECT_EQ(successes, 0);
	EXPECT_EQ(failure, "publication_unconfirmed");
	auto pinned = saved;
	saved.clear();
	++job.input_cutoff;
	attempt();
	EXPECT_EQ(loads, 1);
	EXPECT_EQ(writes, 1);
	EXPECT_EQ(failure, "committed_snapshot_unavailable");
	EXPECT_GT(retry_at, 0);
	++job.attempts;
	attempt();
	EXPECT_EQ(retry_at, 0);
	saved = pinned;
	attempt();
	EXPECT_TRUE(failure.empty());
	EXPECT_EQ(successes, 1);
	EXPECT_EQ(loads, 1);
}
TEST_F(WorkerRenewal, RejectsConflictAndDivergentCommittedDigest) {
	attempt(Fault::conflict);
	EXPECT_EQ(successes, 0);
	EXPECT_EQ(failure, "publication_conflict");
	EXPECT_EQ(retry_at, 0);
	visible.reset();
	lease.committed.digest = std::string(64, '0');
	attempt();
	EXPECT_EQ(failure, "committed_digest_mismatch");
	EXPECT_EQ(retry_at, 0);
	EXPECT_EQ(lease.commits, 1);
	EXPECT_EQ(writes, 1);
}
TEST_F(WorkerRenewal, UncommittedSnapshotDoesNotPinNewHolder) {
	attempt(Fault::lose_after_save);
	EXPECT_EQ(lease.commits, 0);
	EXPECT_EQ(writes, 0);
	lease.held = true;
	++job.input_cutoff;
	attempt();
	EXPECT_EQ(loads, 2);
	EXPECT_EQ(lease.committed.cutoff, job.input_cutoff);
	EXPECT_EQ(successes, 1);
}
TEST_F(WorkerRenewal, AmbiguousCommitNeverMarksPinnedResultFailed) {
	job.attempts = 1;
	lease.throw_after_commit = true;
	attempt();
	EXPECT_EQ(writes, 0);
	EXPECT_TRUE(failure.empty());
	EXPECT_EQ(retry_at, -1);
	lease.throw_after_commit = false;
	job.input_cutoff += 10;
	attempt();
	EXPECT_EQ(writes, 1);
	EXPECT_EQ(loads, 1);
	EXPECT_EQ(successes, 1);
}

TEST_F(WorkerRenewal, LostLeaseAfterCommitRecoversOnlyPinnedInput) {
	lease.lose_after_commit = true;
	attempt();
	ASSERT_EQ(lease.commits, 1);
	ASSERT_EQ(writes, 0);
	ASSERT_EQ(successes, 0);
	auto digest = lease.committed.digest;
	auto cutoff = lease.committed.cutoff;
	lease.lose_after_commit = false;
	lease.held = true;
	++job.input_cutoff;
	input.set_truncated(true);
	attempt();
	EXPECT_EQ(successes, 1);
	EXPECT_EQ(loads, 1);
	EXPECT_EQ(writes, 1);
	EXPECT_EQ(lease.committed.cutoff, cutoff);
	EXPECT_EQ(lease.committed.digest, digest);
	++lease.committed.revision;
	attempt();
	EXPECT_EQ(writes, 1);
	EXPECT_EQ(loads, 1);
	EXPECT_EQ(successes, 0);
}
TEST_F(WorkerRenewal, RejectsTamperedSnapshotAndExpiredRecoveryBudget) {
	attempt(Fault::hidden);
	ASSERT_EQ(saved.size(), 1u);
	auto pinned = saved;
	saved.front().digest = std::string(64, 'a');
	attempt();
	EXPECT_EQ(failure, "committed_snapshot_invalid");
	EXPECT_EQ(retry_at, 0);
	saved = pinned;
	lease.committed.cutoff = unix_nano(now() - 5min);
	attempt();
	EXPECT_EQ(failure, "committed_recovery_timeout");
	EXPECT_EQ(retry_at, 0);
	EXPECT_EQ(writes, 1);
}
TEST_F(WorkerRenewal, RenewsDuringProcessingAndStopsOnFencingLoss) {
	causality::LocalLeaseCoordinator local;
	auto held = local.acquire("partition", "worker", 300ms);
	ASSERT_TRUE(held);
	auto logger = log::Logger::discard();
	causality::LeaseHeartbeat keep(local, *held, 300ms, logger);
	std::this_thread::sleep_for(650ms);
	EXPECT_FALSE(local.acquire("partition", "peer", 300ms));
	local.release(*held);
	auto next = local.acquire("partition", "peer", 1s);
	ASSERT_TRUE(next);
	EXPECT_FALSE(sleep_for(keep.token(), 1s));
	EXPECT_FALSE(keep.finish());
	EXPECT_TRUE(local.valid(*next));
}
TEST_F(WorkerRenewal, EndsBeforeGuardReleasesLease) {
	causality::LocalLeaseCoordinator local;
	auto held = local.acquire("queue", "w", 5s);
	ASSERT_TRUE(held);
	auto logger = log::Logger::discard();
	auto start = std::chrono::steady_clock::now();
	{
		causality::LeaseHeartbeat keep(local, *held, 5s, logger);
		EXPECT_TRUE(keep.finish());
	}
	EXPECT_LT(std::chrono::steady_clock::now() - start, 1s);
	EXPECT_TRUE(local.acquire("queue", "peer", 1s).has_value());
}
}  // namespace
}  // namespace etrace
