#include "capture/local_config.h"

#include <sys/un.h>
#include <algorithm>
#include <filesystem>
#include <set>

#include "agent/source/offcpu/budget.h"
#include "platform/digest.h"

namespace etrace::capture {
namespace {
namespace fs = std::filesystem;
using namespace std::chrono;

bool identifier(const std::string& text) {
	return !text.empty() && text.size() <= 128 && text != "." && text != ".." &&
	       text.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.-") ==
	               std::string::npos;
}

bool absolute_path(const fs::path& path) {
	return path.is_absolute() && path.has_filename() && path.string().find('\0') == std::string::npos &&
	       path.lexically_normal().string() == path.string();
}

void check_keys(const YAML::Node& n, int depth, size_t& nodes) {
	if (++nodes > 4096 || depth > 12 || n.IsNull())
		throw Error("invalid local config depth or null value");
	if (n.IsMap()) {
		std::set<std::string> unique;
		for (const auto& kv : n) {
			if (!kv.first.IsScalar() || !unique.insert(kv.first.Scalar()).second)
				throw Error("invalid or duplicate local configuration key");
			check_keys(kv.second, depth + 1, nodes);
		}
	}
	if (n.IsSequence())
		for (const auto& item : n)
			check_keys(item, depth + 1, nodes);
}

struct Limits {
	uint64_t wal_bytes_total = 128 << 20, working_bytes = 512 << 20, free_space_floor = 1 << 30,
	         write_bytes_per_second = 2 << 20;
	uint32_t concurrent_solves = 1;
};
void decode_fields(config::Fields& f, Limits& o) {
	f("wal_bytes_total", o.wal_bytes_total)("working_bytes", o.working_bytes)(
	        "free_space_floor", o.free_space_floor)("write_bytes_per_second", o.write_bytes_per_second)(
	        "concurrent_solves", o.concurrent_solves);
}

struct Retention : recorder::HistoryOptions {};
void decode_fields(config::Fields& f, Retention& r) {
	Duration age = r.segment_age, history = r.history, ttl = r.archive_ttl;
	f("history", history)("segment_bytes", r.segment_bytes)("segment_age", age)("history_bytes", r.history_bytes)(
	        "archive_bytes", r.archive_bytes)("archive_ttl", ttl)("max_pins", r.max_pins);
	for (Duration value : {age, history, ttl})
		if (value < 1ms || value % 1ms != 0ns)
			throw Error("recorder durations must use whole milliseconds");
	r.history = duration_cast<milliseconds>(history);
	r.segment_age = duration_cast<milliseconds>(age);
	r.archive_ttl = duration_cast<milliseconds>(ttl);
}
}  // namespace

void decode_fields(config::Fields& f, Control& c) {
	uint32_t group = UINT32_MAX;
	f("socket", c.socket)("allowed_uids", c.allowed_uids)("group", group);
	if (group != UINT32_MAX)
		c.group = group;
}
void decode_fields(config::Fields& f, Baseline& b) {
	f("interval", b.interval)("min_block", b.min_block)("sample_percent", b.sample_percent)(
	        "chain_depth", b.chain_depth)("user_stacks", b.user_stacks)("gpu_host_wait", b.gpu_host_wait)(
	        "gpu_launches", b.gpu_launches);
}
void RollingPpmPolicy::validate() const {
	if (!enabled)
		return;
	if (!max_duration_s || max_duration_s > 300 || enhanced_ppm > 1'000'000 ||
	    base_ppm > UINT32_MAX - reserve_ppm || enhanced_ppm <= base_ppm + reserve_ppm)
		throw Error("invalid rolling ppm budget policy");
}
void decode_fields(config::Fields& f, RollingPpmPolicy& p) {
	f("enabled", p.enabled)("base_ppm", p.base_ppm)("enhanced_ppm", p.enhanced_ppm)("reserve_ppm", p.reserve_ppm)(
	        "max_duration_s", p.max_duration_s);
}
void decode_fields(config::Fields& f, Incident& i) {
	f("enabled", i.enabled)("before", i.before)("after", i.after)("max_probe_ttl", i.max_probe_ttl)(
	        "max_rounds", i.max_rounds)("max_active_per_host", i.max_active_per_host)(
	        "max_incidents_per_hour", i.max_incidents_per_hour)("min_free_bytes", i.min_free_bytes)("rolling_ppm",
	                                                                                                i.rolling_ppm);
}
void decode_fields(config::Fields& f, LocalConfig& c) {
	Retention r;
	Limits l;
	std::string state;
	c.facts.batch.max_bytes = 1 << 20;
	c.facts.batch.max_events = 512;
	c.facts.clock_mode = "kernel";
	c.facts.max_map_bytes = 64 << 20;
	c.facts.max_rss_bytes = 256 << 20;
	c.facts.require_bpf_measurement = true;
	f("schema", c.schema)("host_id", c.host_id)("tenant", c.tenant)("state_dir", state)("control", c.control)(
	        "baseline", c.baseline)("causality", c.facts)("recorder", r)("limits", l)("incident", c.incident);
	f("host_budget", c.host_budget)("static_grant", c.static_grant);
	c.recorder = r;
	c.recorder.state_dir = state;
	c.recorder.working_bytes = l.working_bytes;
	c.recorder.free_space_floor = l.free_space_floor;
	c.recorder.write_bytes_per_second = l.write_bytes_per_second;
	c.wal_bytes_total = l.wal_bytes_total;
	c.concurrent_solves = l.concurrent_solves;
	c.recorder.wal_bytes = l.wal_bytes_total / 4;
}

size_t LocalConfig::frame_limit() const {
	return std::min<uint64_t>(8 << 20, recorder.segment_bytes - 4096);
}
int64_t LocalConfig::fact_wal() const {
	return wal_bytes_total - recorder.wal_bytes - (4 << 20);
}
agent::offcpu::Options LocalConfig::profile() const {
	agent::offcpu::Options p;
	p.target_pid = facts.target_pid;
	p.min_block = baseline.min_block;
	p.slow_event = std::max<Duration>(p.min_block, 20ms);
	p.user_stacks = baseline.user_stacks;
	p.sample_percent = baseline.sample_percent;
	p.chain_depth = baseline.chain_depth;
	p.gpu.enabled = baseline.gpu_host_wait;
	p.gpu.min_wait = baseline.min_block;
	p.gpu.launches = baseline.gpu_launches;
	p.policy.enabled = true;
	p.policy.max_sample_percent = baseline.sample_percent;
	p.policy.min_sample_percent = 1;
	p.policy.max_cpu_ratio = facts.max_cpu_ratio;
	p.policy.max_bpf_ratio = facts.max_bpf_cpu_ratio;
	p.policy.interval = 1s;
	p.policy.target_event_rate = facts.events_per_second;
	p.trace_rate = std::max<uint32_t>(1, facts.events_per_second / 4);
	p.stack_rate = std::max<uint32_t>(1, facts.events_per_second - p.trace_rate);
	p.max_events_per_interval = std::clamp<int64_t>(duration_cast<milliseconds>(baseline.interval).count() *
	                                                        static_cast<int64_t>(facts.events_per_second) / 1000,
	                                                1, 20000);
	p.policy.max_events_per_interval = p.max_events_per_interval;
	p.policy.min_events_per_interval = 1;
	p.map_budget = facts.linux_events ? facts.max_map_bytes / 2 : facts.max_map_bytes;
	p.state_store = agent::offcpu::kStateHash;
	return p;
}
agent::policy::HostResources LocalConfig::host_demand() const {
	auto demand = agent::policy::reservation(facts);
	demand.export_bytes_per_second = 0;
	return {demand, recorder.write_bytes_per_second};
}

void LocalConfig::validate() {
	if (schema != "etrace.local/v1" || !identifier(host_id) || !identifier(tenant) || !identifier(facts.job_id) ||
	    !facts.target_pid || facts.target_pid > INT32_MAX || !absolute_path(recorder.state_dir))
		throw Error(
		        "local mode requires schema etrace.local/v1, host, tenant, absolute state_dir, job and PID");
	std::set<uint32_t> users(control.allowed_uids.begin(), control.allowed_uids.end());
	if (control.socket.empty() || users.empty() || users.size() > 128 ||
	    users.size() != control.allowed_uids.size() || users.contains(UINT32_MAX))
		throw Error("control requires a socket and distinct allowed_uids");
	std::set<std::string> paths;
	for (const auto& path : {control.socket, facts.sdk_socket, facts.trusted_stall_socket}) {
		if (!path.empty() && (!absolute_path(path) || path.size() >= sizeof(sockaddr_un::sun_path) ||
		                      !paths.insert(path).second || !paths.insert(path + ".capabilities").second))
			throw Error("local control, SDK and attestation require distinct absolute socket paths");
	}
	for (const auto& path : {facts.kill_file, facts.clock_file})
		if (!path.empty() && (!absolute_path(path) || !paths.insert(path).second))
			throw Error("local control and input files must have distinct absolute paths");
	if (!facts.sdk_socket.empty() && !facts.storage_source_pid)
		facts.sdk_peer_pid = facts.target_pid;
	if (facts.trusted_stall_pid == facts.target_pid || facts.storage_source_pid == facts.target_pid)
		throw Error("attestor, storage producer and target must use distinct identities");
	if (std::ranges::find(facts.allowed_probes, "cgroup_quota") != facts.allowed_probes.end() &&
	    std::ranges::find(facts.allowed_probes, "sched_detail") == facts.allowed_probes.end())
		throw Error("cgroup_quota requires sched_detail authorization");
	facts.validate();
	static_grant.validate();
	if (host_budget.enabled()) {
		host_budget.validate();
		if (host_budget.directory == recorder.state_dir)
			throw Error("host budget requires a dedicated directory");
		host_budget.check(host_demand());
	}
	if (static_grant.enabled && (!host_budget.enabled() || !incident.enabled))
		throw Error("static grant requires incident and host budget");
	if (baseline.interval < 100ms || baseline.interval > 60s || baseline.min_block < 1us ||
	    baseline.min_block > 60s || baseline.sample_percent < 1 ||
	    (baseline.gpu_launches && !baseline.gpu_host_wait))
		throw Error("invalid local baseline interval, sampling or GPU settings");
	profile().validate();
	const auto& r = recorder;
	if (r.segment_bytes < 131072 || r.segment_bytes > (64 << 20) || r.history < 2 * r.segment_age ||
	    r.segment_age > 5min || r.history > 24h || r.history_bytes < 2 * r.segment_bytes ||
	    r.history_bytes > (1ULL << 40) || r.archive_bytes < r.segment_bytes || r.archive_bytes > (1ULL << 40) ||
	    r.working_bytes < r.segment_bytes || r.working_bytes > (1ULL << 40) || !r.max_pins || r.max_pins > 32 ||
	    r.archive_ttl > 24h * 365 || !r.free_space_floor || r.free_space_floor > (1ULL << 40) ||
	    !r.write_bytes_per_second || r.write_bytes_per_second > (1ULL << 32) || concurrent_solves != 1 ||
	    wal_bytes_total < 16 << 20 || wal_bytes_total > (1ULL << 34) || r.wal_bytes < r.segment_bytes ||
	    (facts.batch.max_bytes + facts.trigger_reserve() > frame_limit()) || !facts.max_rss_bytes ||
	    !facts.max_map_bytes || facts.max_map_bytes > (1ULL << 40))
		throw Error("local recorder or fact frame exceeds bounded storage and runtime limits");
	facts.batch_bytes(static_cast<int>(frame_limit()));
	const auto& i = incident;
	i.rolling_ppm.validate();
	if (i.enabled != facts.adaptive ||
	    (i.enabled && (!facts.triggers() || i.before < 0s || i.before > r.history || i.after < 0s ||
	                   i.after > 300s || i.max_probe_ttl < 1s || i.max_probe_ttl > 300s || !i.max_rounds ||
	                   i.max_rounds > 3 || i.max_active_per_host != 1 || !i.max_incidents_per_hour ||
	                   i.max_incidents_per_hour > 3600 || !i.min_free_bytes)))
		throw Error("invalid incident policy or missing adaptive trigger");
}

agent::policy::HostBudgetConfig standalone_budget(std::string_view raw) {
	if (raw.size() > 65536)
		throw Error("standalone budget exceeds 64 KiB");
	auto root = config::parse_text(raw);
	size_t nodes = 0;
	check_keys(root, 0, nodes);
	agent::policy::HostBudgetConfig budget;
	config::decode(root, budget, "host_budget");
	budget.validate();
	const auto& b = budget.base;
	if (b.events_per_second < 2 || !b.rss_bytes || !b.write_bytes_per_second || !b.cpu_millis ||
	    !b.bpf_cpu_millis || !b.map_bytes)
		throw Error("standalone host_budget requires explicit base resources");
	return budget;
}

void constrain_profile(const agent::policy::HostBudgetConfig& budget, Duration interval,
                       agent::offcpu::Options& profile, agent::FactOptions* facts) {
	auto base = budget.base;
	if (facts && (facts->linux_events || !facts->sdk_socket.empty())) {
		if (base.events_per_second < 3 || base.bpf_cpu_millis < 2 || base.map_bytes < 2)
			throw Error("insufficient standalone budget for simultaneous probes");
		facts->events_per_second = std::min<uint64_t>(facts->events_per_second, base.events_per_second / 2);
		base.events_per_second -= facts->events_per_second;
		facts->max_rss_bytes = base.rss_bytes;
		facts->max_cpu_ratio = std::min(facts->max_cpu_ratio, base.cpu_millis / 1000.0);
		facts->max_map_bytes = base.map_bytes / 2;
		base.map_bytes -= facts->max_map_bytes;
		facts->max_bpf_cpu_ratio = std::min(facts->max_bpf_cpu_ratio, (base.bpf_cpu_millis / 2) / 1000.0);
		base.bpf_cpu_millis -= base.bpf_cpu_millis / 2;
	}
	auto& policy = profile.policy;
	policy.enabled = true;
	policy.interval = 1s;
	policy.min_events_per_interval = 1;
	policy.max_cpu_ratio = std::min(policy.max_cpu_ratio, base.cpu_millis / 1000.0);
	policy.max_bpf_ratio = std::min(policy.max_bpf_ratio, base.bpf_cpu_millis / 1000.0);
	policy.target_event_rate = std::min<double>(policy.target_event_rate, base.events_per_second);
	profile.max_events_per_interval = std::min<uint64_t>(profile.max_events_per_interval, base.events_per_second);
	policy.max_events_per_interval = profile.max_events_per_interval;
	policy.max_sample_percent = profile.sample_percent;
	policy.min_sample_percent = std::min(1, profile.sample_percent);
	agent::offcpu::apply_host_budget(std::span(&profile, 1), interval, base);
	profile.validate();
}

LocalConfig parse_local(std::string_view raw) {
	if (raw.size() > 1 << 20)
		throw Error("local configuration exceeds 1 MiB");
	auto root = config::parse_text(raw);
	size_t nodes = 0;
	check_keys(root, 0, nodes);
	LocalConfig out;
	config::decode(root, out, "");
	out.digest = sha256_hex(YAML::Dump(root));
	return out;
}

}  // namespace etrace::capture
