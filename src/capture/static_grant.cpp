#include "capture/static_grant.h"

#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <cstdlib>
#include <filesystem>
#include <nlohmann/json.hpp>
#include <set>

#include "agent/freeze_file.h"
#include "agent/source/time_sync.h"
#include "capture/authority_file.h"
#include "capture/local_config.h"
#include "platform/digest.h"
#include "platform/hex.h"
#include "recorder/io.h"

namespace etrace::capture {
namespace {
namespace fs = std::filesystem;
namespace io = recorder::io;
using Json = nlohmann::json;
using namespace std::chrono;

Json read_document(const fs::path& path, const std::string& lease_uid = {}) {
	auto raw = read_authority_file(path, 16384);
	if (raw.back() == '\n')
		raw.pop_back();
	auto doc = Json::parse(
	        raw,
	        [](int depth, Json::parse_event_t, Json&) {
		        if (depth > 4)
			        throw Error("invalid static grant depth");
		        return true;
	        },
	        false);
	if (!doc.is_object() || doc.dump() != raw)
		throw Error("noncanonical grant document");
	if (!lease_uid.empty()) {
		const auto time = duration_cast<nanoseconds>(steady_clock::now().time_since_epoch()).count();
		if (doc.size() != 4 || doc.at("schema") != "etrace.supervised-grant/v1" ||
		    doc.at("lease_uid") != lease_uid || !doc.at("monotonic_deadline_ns").is_number_unsigned())
			throw Error("missing independent grant supervision");
		const auto deadline = doc.at("monotonic_deadline_ns").get<uint64_t>();
		if (time <= 0 || deadline <= static_cast<uint64_t>(time) ||
		    deadline - static_cast<uint64_t>(time) > 3000000000ULL)
			throw Error("expired or invalid supervisor pulse");
		auto permit = std::move(doc.at("permit"));
		doc = std::move(permit);
	}
	if (!doc.is_object() || doc.size() != 24 || doc.at("schema") != "etrace.static-grant/v1" ||
	    !doc.at("grant_id").is_string())
		throw Error("noncanonical static grant");
	const auto id = doc.at("grant_id").get<std::string>();
	doc.erase("grant_id");
	if (!is_lower_hex(id, 64) || sha256_hex(doc.dump()) != id)
		throw Error("static grant digest mismatch");
	doc["grant_id"] = id;
	return doc;
}

int64_t positive(const Json& obj, const char* key) {
	const auto& value = obj.at(key);
	if (!value.is_number_unsigned() || !value.get<uint64_t>() || value.get<uint64_t>() >= INT64_MAX)
		throw Error("invalid static grant integer");
	return value.get<int64_t>();
}

void check_resources(const Json& limits, const agent::policy::HostResources& demand) {
	if (!limits.is_object() || limits.size() != 7)
		throw Error("invalid static grant resource vector");
	auto limit = [&](const char* key) { return static_cast<uint64_t>(positive(limits, key)); };
	agent::policy::HostResources capacity{
	        {limit("events_per_second"), limit("export_bytes_per_second"), limit("rss_bytes"), limit("map_bytes"),
	         limit("cpu_millis"), limit("bpf_cpu_millis")},
	        limit("write_bytes_per_second")};
	if (!demand.exceeds(capacity).empty())
		throw Error("static grant below session reservation");
}

bool bounded_clock(const agent::FactOptions& facts, int64_t wall, int64_t limit) {
	if (limit <= 0 || limit > 1000000000 || !facts.clock_error_ns ||
	    facts.clock_error_ns > static_cast<uint64_t>(limit))
		return false;
	const auto sync = agent::read_sync(facts.clock_mode, facts.clock_file, wall);
	return sync.synced && facts.clock_error_ns + sync.error_ns + static_cast<uint64_t>(std::abs(sync.offset_ns)) <=
	                              static_cast<uint64_t>(limit);
}

void commit(const fs::path& root, const Json& grant) {
	const auto path = root / "static-grant-state.json";
	auto dir = io::parent(path);
	struct stat owner{};
	if (::fstat(dir.get(), &owner) || owner.st_uid != ::geteuid() || (owner.st_mode & 07777) != 0700)
		throw Error("unsafe static grant ledger directory");
	auto lock = io::open(root / "static-grant.lock", O_CREAT | O_RDWR);
	if (::fstat(lock.get(), &owner) || !S_ISREG(owner.st_mode) || owner.st_uid != ::geteuid() ||
	    owner.st_nlink != 1 || (owner.st_mode & 07777) != 0600)
		throw Error("unsafe static grant lock");
	if (::flock(lock.get(), LOCK_EX | LOCK_NB))
		throw Error("static grant ledger busy");
	struct stat st{};
	if (::fstatat(dir.get(), path.filename().c_str(), &st, AT_SYMLINK_NOFOLLOW) == 0) {
		const auto prior = read_document(path);
		if (prior.at("authority") != grant.at("authority") ||
		    positive(prior, "allocation_epoch") >= positive(grant, "allocation_epoch") ||
		    positive(prior, "fence") >= positive(grant, "fence") ||
		    positive(prior, "not_after_ns") > positive(grant, "not_before_ns"))
			throw Error("replayed, conflicting or overlapping static grant");
	} else if (errno != ENOENT) {
		io::fail("read static grant ledger");
	}
	// Spending the entire permit before exposing a plan makes a crash fail closed.
	io::replace(path, grant.dump());
}

}  // namespace

void decode_fields(config::Fields& f, StaticGrantPolicy& p) {
	p.enabled = true;
	f("file", p.file)("authority", p.authority)("site", p.site)("cluster_uid", p.cluster_uid)("rack", p.rack)(
	        "job_attempt", p.job_attempt)("binding_id", p.binding_id)("domains", p.domains)(
	        "topology_version", p.topology_version)("binding_generation", p.binding_generation);
	f("lease_uid", p.lease_uid);
}

bool valid_grant_identifier(const std::string& id) {
	return !id.empty() && id.size() <= 128 && id != "." && id != ".." &&
	       id.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.-") ==
	               std::string::npos;
}

void validate_grant_site(const std::string& authority, const std::string& site, const std::string& cluster,
                         const std::string& rack, const std::vector<std::string>& domains, int64_t version) {
	if (version < 1 || domains.size() > 32 ||
	    std::set<std::string>(domains.begin(), domains.end()).size() != domains.size() ||
	    !std::ranges::all_of(domains, valid_grant_identifier))
		throw Error("invalid grant topology");
	for (const auto* value : {&authority, &site, &cluster, &rack})
		if (!valid_grant_identifier(*value))
			throw Error("missing or invalid grant site");
}

void StaticGrantPolicy::validate() const {
	if (!enabled)
		return;
	validate_grant_site(authority, site, cluster_uid, rack, domains, topology_version);
	const fs::path path(file);
	if (!path.is_absolute() || !path.has_filename() || path.lexically_normal() != path ||
	    file.find('\0') != std::string::npos || binding_generation < 1 ||
	    (!lease_uid.empty() && !valid_grant_identifier(lease_uid)))
		throw Error("invalid static grant policy");
	for (const auto* value : {&job_attempt, &binding_id})
		if (!valid_grant_identifier(*value))
			throw Error("missing or invalid static grant scope");
}

StaticGrantGate::StaticGrantGate(const LocalConfig& config, std::string boot_id, std::string process_birth)
    : StaticGrantGate({config.static_grant, config.facts, config.host_id, config.tenant, config.host_budget.directory,
                       config.host_demand()},
                      std::move(boot_id), std::move(process_birth)) {}

StaticGrantGate::StaticGrantGate(GrantScope scope, std::string boot_id, std::string process_birth)
    : config_(std::move(scope)), boot_id_(std::move(boot_id)), process_birth_(std::move(process_birth)) {}

PermitWindow StaticGrantGate::consume(Duration requested, uint64_t previous_fence, int64_t trigger_deadline_ns,
                                      Time now, steady_clock::time_point monotonic) const {
	const auto& policy = config_.static_grant;
	const auto start = unix_nano(now);
	if (start <= 0 || requested < 1s || requested > 300s || previous_fence >= INT64_MAX - 1 ||
	    start > INT64_MAX - requested.count())
		throw Error("invalid local grant window");
	PermitWindow result{monotonic + requested, start, start + requested.count(), previous_fence + 1, {}};
	if (policy.enabled) {
		policy.validate();
		if (config_.directory.empty() || !valid_grant_identifier(boot_id_) || process_birth_.empty() ||
		    agent::freeze_state(config_.facts.kill_file) != agent::FreezeState::active)
			throw Error("static enhancement unavailable");
		const auto doc = read_document(policy.file, policy.lease_uid);
		result.grant_id = doc.at("grant_id").get<std::string>();
		if (doc.at("authority") != policy.authority || doc.at("tenant") != config_.tenant ||
		    doc.at("job_id") != config_.facts.job_id || doc.at("host_id") != config_.host_id ||
		    doc.at("boot_id") != boot_id_ || doc.at("job_attempt") != policy.job_attempt ||
		    doc.at("site") != policy.site || doc.at("cluster_uid") != policy.cluster_uid ||
		    doc.at("rack") != policy.rack || doc.at("domains") != policy.domains ||
		    doc.at("binding_id") != policy.binding_id ||
		    positive(doc, "topology_version") != policy.topology_version ||
		    positive(doc, "binding_generation") != policy.binding_generation ||
		    positive(doc, "target_pid") != config_.facts.target_pid ||
		    std::to_string(positive(doc, "process_birth")) != process_birth_)
			throw Error("static grant identity mismatch");
		check_resources(doc.at("resource_vector"), config_.demand);
		const auto ttl = positive(doc, "max_ttl_seconds");
		const auto error = positive(doc, "clock_error_ns");
		const auto begin = positive(doc, "not_before_ns");
		const auto end = positive(doc, "not_after_ns");
		const auto fence = positive(doc, "fence");
		if (ttl < 2 || ttl > 300 || !bounded_clock(config_.facts, start, error) || end <= begin ||
		    end - begin > duration_cast<Duration>(24h).count() || start - error < begin ||
		    end - start <= error + 3000000000 || fence != positive(doc, "allocation_epoch"))
			throw Error("expired, uncertain or invalid static grant bounds");
		const auto available = Duration(end - start - error) - 1s;
		const auto ttl_ns = std::min({requested, Duration(seconds(ttl)), available});
		if (ttl_ns < 2s)
			throw Error("insufficient remaining static grant lifetime");
		result.expires_ns = start + ttl_ns.count();
		result.deadline = monotonic + ttl_ns;
		result.fence = std::max(result.fence, static_cast<uint64_t>(fence));
		if (trigger_deadline_ns <= result.expires_ns)
			throw Error("trigger too old to authorize plan");
		commit(config_.directory, doc);
	} else if (trigger_deadline_ns <= result.expires_ns) {
		throw Error("trigger too old to authorize plan");
	}
	return result;
}

bool StaticGrantGate::installed(const std::string& grant_id, Time wall) const {
	if (!config_.static_grant.enabled)
		return true;
	try {
		if (agent::freeze_state(config_.facts.kill_file) != agent::FreezeState::active)
			return false;
		const auto& policy = config_.static_grant;
		const auto doc = read_document(policy.file, policy.lease_uid);
		const auto observed = unix_nano(wall);
		const auto error = positive(doc, "clock_error_ns");
		return observed > 0 && doc.at("grant_id") == grant_id &&
		       bounded_clock(config_.facts, observed, error) &&
		       observed - error >= positive(doc, "not_before_ns") &&
		       positive(doc, "not_after_ns") - observed > error;
	} catch (const std::exception&) {
		return false;
	}
}
}  // namespace etrace::capture
