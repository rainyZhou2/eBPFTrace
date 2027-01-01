#include "capture/local_plan.h"

#include <fcntl.h>
#include <sys/resource.h>
#include <unistd.h>

#include <algorithm>
#include <nlohmann/json.hpp>

#include "agent/plugin.h"
#include "analysis/probe_plan.h"
#include "core/causality/trigger_validation.h"
#include "platform/digest.h"
#include "platform/hex.h"
#include "platform/sync.h"
#include "recorder/io.h"
#include "toolkit/replay_service.h"
#include "toolkit/window_builder.h"

namespace etrace::capture {
namespace {
namespace fs = std::filesystem;
namespace io = recorder::io;
namespace v1 = causality::v1;
namespace pb = recorder::pb;
using namespace std::chrono;

struct Change {
	explicit Change(std::binary_semaphore& gate) : gate_(gate) {
		if (!gate_.try_acquire_for(5s))
			throw Error("local plan journal stalled");
	}
	~Change() { gate_.release(); }
	Change(const Change&) = delete;
	Change& operator=(const Change&) = delete;
	std::binary_semaphore& gate_;
};

std::string read_state(const fs::path& path) {
	auto file = io::open(path, O_RDONLY);
	auto size = file.size();
	if (!size || size > (1 << 20))
		throw Error("invalid persisted local plan state");
	return file.read(0, size);
}
}  // namespace

CaptureStageTiming CaptureStageTiming::sample(Duration elapsed) {
	const auto ns = static_cast<uint64_t>(std::max(Duration::zero(), elapsed).count());
	return {1, ns, ns};
}

void CaptureStageTiming::merge(const CaptureStageTiming& other) {
	count += other.count;
	sum_ns += other.sum_ns;
	max_ns = std::max(max_ns, other.max_ns);
}

LocalPlanStore::Timings LocalPlanStore::timings() const {
	std::lock_guard lock(mutex_);
	return timings_;
}

LocalPlanStore::LocalPlanStore(const LocalConfig& config, recorder::History& history, log::Logger logger,
                               const pb::CaptureMetadata& target)
    : config_(config),
      permits_(config, target.boot_id(), target.process_generation()),
      rolling_budget_(causality::RollingBudgetConfig{
              .base_ppm = config.incident.rolling_ppm.base_ppm,
              .enhanced_ppm = config.incident.rolling_ppm.enhanced_ppm,
              .reserve_ppm = config.incident.rolling_ppm.reserve_ppm,
              .max_duration_s = config.incident.rolling_ppm.max_duration_s,
      }),
      history_(history),
      log_(std::move(logger)) {
	const auto& root = config_.recorder.state_dir;
	if (fs::exists(root / "grant.pb")) {
		if (!grant_.ParseFromString(read_state(root / "grant.pb")) || !grant_.fence() ||
		    grant_.fence() >= INT64_MAX || grant_.policy_epoch() != 2 * grant_.fence() + grant_.revoked() ||
		    grant_.plan().host() != config.host_id ||
		    grant_.plan_id() != causality::plan_identifier(grant_.diagnosis_id(), grant_.revision(),
		                                                   grant_.plan(), 2 * grant_.fence()))
			throw Error("invalid local grant journal");
		if (!grant_.revoked()) {
			if (config_.incident.rolling_ppm.enabled) {
				const int64_t start_s = std::max<int64_t>(0, grant_.grant_start_ns() / 1'000'000'000LL);
				const int64_t raw_span_ns = std::max<int64_t>(
				        1'000'000'000LL, grant_.expires_ns() - grant_.grant_start_ns());
				const uint32_t full_ttl_s = static_cast<uint32_t>(
				        std::clamp<int64_t>((raw_span_ns + 999'999'999LL) / 1'000'000'000LL, 1,
				                            config_.incident.rolling_ppm.max_duration_s));
				rolling_budget_.recover_unresolved(grant_.diagnosis_id(), grant_.revision(), start_s,
				                                   full_ttl_s);
			}
			cancel();
		}
	}
	if (fs::exists(root / "triggers.json")) {
		incidents_ = nlohmann::json::parse(read_state(root / "triggers.json")).get<decltype(incidents_)>();
		if (incidents_.size() > 3600 ||
		    !std::ranges::is_sorted(incidents_, {}, [](const auto& p) { return p.first; }) ||
		    !std::ranges::all_of(incidents_,
		                         [](const auto& p) { return p.first > 0 && is_lower_hex(p.second, 64); }))
			throw Error("invalid trigger journal");
	}
}

void LocalPlanStore::committed(const v1::FactBatch& batch) {
	if (!config_.incident.enabled)
		return;
	evidence_.push_back(batch);
	events_ += batch.events_size();
	bytes_ += batch.ByteSizeLong();
	while (events_ > 50000 || bytes_ > (8 << 20)) {
		bytes_ -= evidence_.front().ByteSizeLong();
		events_ -= evidence_.front().events_size();
		evidence_.pop_front();
	}
	if (!batch.has_trigger())
		return;
	const auto& opt = config_.facts;
	const auto& policy = config_.incident;
	const auto now_ns = unix_nano(now());
	const auto id = sha256_hex(config_.tenant + "/" + opt.job_id + "/" + config_.host_id + "/" + batch.batch_id());
	while (!incidents_.empty() && incidents_.front().first < now_ns - duration_cast<Duration>(1h).count())
		incidents_.pop_front();
	if (std::ranges::any_of(incidents_, [&](const auto& row) { return row.second == id; })) {
		++coalesced_;
		return;
	}
	if (incidents_.size() >= policy.max_incidents_per_hour ||
	    (!incidents_.empty() && incidents_.back().first > now_ns) ||
	    fs::space(config_.recorder.state_dir).available < policy.min_free_bytes) {
		++rejected_;
		return;
	}
	Assignment parent;
	uint64_t generation;
	{
		std::lock_guard lock(mutex_);
		generation = generation_;
		if (applied_ && deadline_ > Clock::now() && !grant_.revoked() && !batch.trigger().parent_id().empty())
			parent = grant_;
	}
	auto request = causality::capture_request(
	        batch, parent.has_plan() ? &parent : nullptr, now_ns,
	        {opt.trigger_wait_ns, opt.trigger_p99_ns, opt.slo.step_ns, opt.slo.ttft_ns, opt.slo.tpot_ns});
	if (!request || request->job_id() != opt.job_id) {
		++rejected_;
		log_.warn("local trigger failed validation", {{"incident", id}});
		return;
	}
	const auto pin_begin = Clock::now();
	try {
		history_.pin(id, id, duration_cast<milliseconds>(policy.before),
		             duration_cast<milliseconds>(policy.after), toolkit::proto_json(request->target()));
	} catch (const recorder::ArchiveLimit& e) {
		++rejected_;
		log_.warn("trigger pin rejected", {{"incident", id}, {"err", e}});
		return;
	}
	const auto sample = CaptureStageTiming::sample(Clock::now() - pin_begin);
	{
		std::lock_guard lock(mutex_);
		timings_.trigger_to_pin.merge(sample);
	}
	auto next = incidents_;
	next.emplace_back(now_ns, id);
	io::replace(config_.recorder.state_dir / "triggers.json", nlohmann::json(next).dump());
	incidents_ = std::move(next);
	++triggered_;
	if (request->round() >= policy.max_rounds || !opt.auto_followups)
		return;
	Task pending{id, {evidence_.begin(), evidence_.end()}, std::move(*request), generation};
	std::lock_guard lock(mutex_);
	if (pressure_ || task_ || generation_ != generation)
		++rejected_;
	else
		task_ = std::move(pending);
}

void LocalPlanStore::propose(const Task& task, std::stop_token stop) {
	if (config_.static_grant.enabled && !fs::exists(config_.static_grant.file))
		throw Error("no static enhancement permit installed");
	const auto& opt = config_.facts;
	causality::SolveBudget budget;
	budget.stop = stop;
	budget.deadline = Clock::now() + 3s;
	auto windows =
	        toolkit::build_windows(task.facts, config_.tenant, opt.job_id, task.request.target(), false, budget);
	if (windows.empty() || windows.front().truncated())
		throw Error("local planning window incomplete");
	const auto& w = windows.front();
	if (task.request.trigger().reason() == "p99") {
		auto scope = std::ranges::find_if(w.events(), [&](const auto& e) {
			return causality::key(e.id()) == causality::key(w.target());
		});
		if (scope == w.events().end() || !causality::verify_samples(w, task.request.trigger(), *scope))
			throw Error("comparable quantile samples unavailable");
	}
	auto diagnosis = toolkit::replay(w, {.budget = budget});
	const auto& plan = diagnosis.suggested_probe_plan();
	if (diagnosis.status() == "FAILED" || diagnosis.truncated() || plan.sources().empty() ||
	    plan.sources_size() > 8 || plan.provider() != "etrace-linux" || plan.host() != config_.host_id ||
	    !plan.ttl_seconds() || plan.comparison() != task.request.trigger().comparison() ||
	    plan.estimated_events_per_second() > opt.events_per_second ||
	    std::ranges::any_of(plan.sources(), [&](const auto& source) {
		    return std::ranges::find(opt.allowed_probes, source) == opt.allowed_probes.end();
	    }))
		throw Error("no admissible local probe plan");
	Change change(changes_);
	Assignment next;
	uint64_t previous;
	{
		std::lock_guard lock(mutex_);
		if (pressure_ || generation_ != task.generation || (grant_.has_plan() && !grant_.revoked()) ||
		    grant_.fence() >= INT64_MAX - 1 || budget.interrupted())
			throw Error("local grant unavailable or superseded");
		previous = grant_.fence();
	}
	const auto ttl = std::min<Duration>(seconds(plan.ttl_seconds()), config_.incident.max_probe_ttl);
	const auto now_tp = now();
	const auto now_s = duration_cast<seconds>(now_tp.time_since_epoch()).count();
	const auto ttl_s = static_cast<uint32_t>(std::max<int64_t>(1, duration_cast<seconds>(ttl).count()));
	if (!reserve_rolling_budget(task.id, w.revision(), now_s, ttl_s))
		throw Error("rolling ppm budget exhausted");
	const auto started = Clock::now();
	const auto permit = permits_.consume(ttl, previous, task.request.trigger_deadline_ns(), now_tp, started);
	next.set_fence(permit.fence);
	next.set_grant_start_ns(permit.issued_ns);
	next.set_issued_ns(permit.issued_ns);
	next.set_expires_ns(permit.expires_ns);
	next.set_round(task.request.round());
	next.set_policy_epoch(2 * next.fence());
	next.set_diagnosis_id(task.id);
	next.set_revision(w.revision());
	*next.mutable_plan() = plan;
	next.set_plan_id(causality::plan_identifier(task.id, next.revision(), plan, next.policy_epoch()));
	persist(next);
	std::lock_guard lock(mutex_);
	grant_ = std::move(next);
	deadline_ = permit.deadline;
	grant_issued_at_ = started;
	permit_id_ = permit.grant_id;
	applied_ = false;
}

void LocalPlanStore::work(std::stop_token stop) {
	if (::setpriority(PRIO_PROCESS, 0, 10))
		log_.warn("local planner priority unchanged");
	while (sleep_for(stop, 100ms)) {
		if (config_.static_grant.enabled)
			checked();
		std::optional<Task> next;
		{
			std::lock_guard lock(mutex_);
			next.swap(task_);
		}
		if (!next)
			continue;
		try {
			propose(*next, stop);
		} catch (const std::exception& e) {
			++rejected_;
			log_.warn("local incident retained without escalation", {{"incident", next->id}, {"err", e}});
		}
	}
}

void LocalPlanStore::persist(const Assignment& grant) {
	io::replace(config_.recorder.state_dir / "grant.pb", grant.SerializeAsString());
}

LocalPlanStore::Assignment LocalPlanStore::current(const v1::PlanRequest& request) {
	if (request.job_id() != config_.facts.job_id || request.host_id() != config_.host_id ||
	    request.control_version() != 2)
		throw Error("local plan scope mismatch");
	return checked();
}

LocalPlanStore::Assignment LocalPlanStore::checked() {
	std::string id, permit;
	bool active;
	{
		std::lock_guard lock(mutex_);
		if (!grant_.has_plan() || grant_.revoked())
			return grant_;
		id = grant_.plan_id();
		permit = permit_id_;
	}
	const bool installed = permits_.installed(permit, now());
	{
		std::lock_guard lock(mutex_);
		if (grant_.plan_id() != id)
			return {};
		const auto t = unix_nano(now());
		active = installed && !pressure_ && Clock::now() < deadline_ && t < grant_.expires_ns() &&
		         t >= grant_.grant_start_ns();
		if (active || grant_.revoked())
			return grant_;
	}
	revoke(id);
	std::lock_guard lock(mutex_);
	return grant_.plan_id() == id ? grant_ : Assignment{};
}

void LocalPlanStore::outcome(const v1::PlanOutcome& receipt) {
	if (receipt.job_id() != config_.facts.job_id || receipt.host() != config_.host_id || receipt.plan_id().empty())
		throw agent::PermanentError("invalid local outcome scope");
	pb::PlanJournal row;
	row.set_outcome(receipt.SerializeAsString());
	row.set_plan_id(receipt.plan_id());
	row.set_event_kind(receipt.state());
	row.set_correction_seq(receipt.delivery_revision());
	*row.mutable_active_probes() = receipt.active_probes();
	try {
		history_.append(
		        pb::PLAN_JOURNAL, row.SerializeAsString(),
		        sha256_hex(row.plan_id() + "/" + row.event_kind() + "/" + std::to_string(row.correction_seq())),
		        "outcomes");
	} catch (const recorder::Conflict& e) {
		throw agent::PermanentError(e.what());
	}
	{
		std::lock_guard lock(mutex_);
		if (grant_.plan_id() != receipt.plan_id() || grant_.revoked())
			return;
		if (receipt.state() == "APPLIED") {
			if (!applied_ && grant_issued_at_ != Clock::time_point{})
				timings_.plan_to_active.merge(
				        CaptureStageTiming::sample(Clock::now() - grant_issued_at_));
			applied_ = true;
			return;
		}
	}
	if (receipt.state() != "ACCEPTED")
		revoke(receipt.plan_id());
}

void LocalPlanStore::cancel() {
	revoke({});
}

void LocalPlanStore::revoke(const std::string& expected) {
	Change change(changes_);
	Assignment revoked;
	{
		std::lock_guard lock(mutex_);
		if (!expected.empty() && (grant_.revoked() || grant_.plan_id() != expected))
			return;
		++generation_;
		task_.reset();
		applied_ = false;
		deadline_ = {};
		if (!grant_.has_plan() || grant_.revoked())
			return;
		++withdrawn_;
		revoked = grant_;
		revoked.set_revoked(true);
		revoked.set_policy_epoch(grant_.policy_epoch() + 1);
	}
	persist(revoked);
	std::lock_guard lock(mutex_);
	grant_ = std::move(revoked);
}

void LocalPlanStore::pressure(bool high) {
	{
		std::lock_guard lock(mutex_);
		if (pressure_ == high)
			return;
		pressure_ = high;
	}
	if (high)
		cancel();
}

bool LocalPlanStore::reserve_rolling_budget(const std::string& plan_key, uint64_t generation, int64_t now_s,
                                            uint32_t duration_s) {
	if (!config_.incident.rolling_ppm.enabled)
		return true;
	std::lock_guard lock(mutex_);
	return rolling_budget_.reserve(plan_key, generation, now_s, duration_s);
}

uint64_t LocalPlanStore::rolling_spent_ppm_s(int64_t now_s, int64_t window_s) const {
	std::lock_guard lock(mutex_);
	return rolling_budget_.spent_in_window(now_s, window_s);
}
}  // namespace etrace::capture
