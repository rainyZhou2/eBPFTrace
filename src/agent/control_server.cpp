#include "agent/control_server.h"

#include <sys/un.h>
#include <algorithm>
#include <filesystem>
#include <format>
#include <fstream>
#include <nlohmann/json.hpp>
#include <thread>
#include "agent/source/linux/catalog.h"
#include "agent/source/linux/source.h"
#include "agent/source/process_scope.h"
#include "agent/source/sdk_socket.h"
#include "platform/hex.h"

#include "agent/freeze_file.h"
#include "agent/policy/cluster_profile.h"
#include "platform/json_record.h"

namespace etrace::agent {

namespace {

uint64_t verify_target(const DynamicSessionSpec& spec) {
	if (spec.binding_id.empty() || spec.binding_id.size() > 128 ||
	    spec.binding_id.find_first_not_of("0123456789abcdef") != std::string::npos)
		throw Error("invalid binding ID");
	const auto proc = "/proc/" + std::to_string(spec.target_pid);
	const auto birth = birth_ns(proc);
	std::ifstream file(proc + "/cgroup");
	const std::string data{std::istreambuf_iterator<char>(file), {}};
	if (!birth || !matches_pod_cgroup(data, spec.pod_uid, spec.container_id) || birth_ns(proc) != birth)
		throw Error("host PID does not belong to Pod and container");
	return birth;
}

}  // namespace

ControlServer::SessionChange::~SessionChange() {
	std::lock_guard lock(owner.mu_);
	owner.changing_.erase(key);
	owner.reserved_pids_.erase(key);
}

void decode_fields(config::Fields& f, ControlConfig& c) {
	f("multi_bindings", c.multi_bindings)("tenant", c.tenant)("cluster_uid", c.cluster_uid)("node_uid", c.node_uid);
	f("sdk_receive_batch", c.sdk_receive_batch)("batch", c.batch);
	f("http", c.http)("tokens", c.tokens)("allow_unauthenticated", c.allow_unauthenticated)(
	        "max_sessions", c.max_sessions)("socket_dir", c.socket_dir)("allowed_probes", c.allowed_probes)(
	        "require_pod_identity", c.require_pod_identity)("default_cluster_tier", c.default_cluster_tier)(
	        "session_budget", c.session_budget);
}

void ControlConfig::validate() const {
	batch.validate();
	if (multi_bindings &&
	    (!enabled() || !require_pod_identity || allow_unauthenticated || !http.tls.enabled ||
	     !http.tls.require_client_cert || http.tls.insecure_skip_verify || tokens.empty() ||
	     !valid_binding_name(tenant) || !valid_binding_name(cluster_uid) || !valid_binding_name(node_uid)))
		throw Error(
		        "control: multi_bindings requires mTLS, token, require_pod_identity, tenant, cluster_uid and "
		        "node_uid");
	if (!enabled()) {
		return;
	}
	tls::validate_server(http.tls);
	const bool allow_mtls = http.tls.enabled && http.tls.require_client_cert;
	for (const auto& t : tokens) {
		if (t.empty()) {
			throw Error("control: tokens must not contain empty strings");
		}
	}
	if (!allow_unauthenticated && !allow_mtls && tokens.empty()) {
		throw Error("control: requires tokens, mTLS, or explicit allow_unauthenticated");
	}
	if (!http.tls.enabled && !http.tls.allow_insecure && !tokens.empty()) {
		throw Error("control: token authentication over HTTP requires tls.enabled or tls.allow_insecure");
	}
	if (allow_unauthenticated && (!tokens.empty() || require_pod_identity))
		throw Error("control: conflicting authentication modes");
	if (require_pod_identity && (tokens.empty() || allowed_probes.empty() || !http.tls.enabled))
		throw Error("control: Fleet sessions require TLS, tokens and a local probe allowlist");
	for (const auto& probe : allowed_probes)
		if (probe == "sched_base" ||
		    (probe != linux_source::sync_alias &&
		     std::ranges::find(linux_source::names, probe) == linux_source::names.end()))
			throw Error("control: unknown local probe");
	if (!sdk_receive_batch || sdk_receive_batch > SdkSocket::max_receive_batch)
		throw Error("control: invalid SDK receive batch");
	const auto tier = policy::parse_cluster_tier(default_cluster_tier);
	if (!tier || *tier == policy::ClusterTier::custom)
		throw Error("control: invalid default_cluster_tier");
	if (max_sessions == 0 || max_sessions > 256) {
		throw Error("control: max_sessions must be in 1..256");
	}
	if (socket_dir.empty() || !std::filesystem::path(socket_dir).is_absolute()) {
		throw Error("control: socket_dir must be an absolute path");
	}
}

FactOptions DynamicSessionSpec::to_fact_options(const std::string& kill_file) const {
	FactOptions fo;
	fo.cluster_tier = cluster_tier.empty() ? "medium" : cluster_tier;
	policy::apply_cluster_tier(fo.cluster_tier, fo);
	fo.job_id = job_id;
	fo.target_pid = target_pid;
	fo.linux_events = linux_events;
	fo.adaptive = adaptive;
	fo.auto_followups = auto_followups;
	fo.allowed_probes = allowed_probes;
	fo.startup_probes = startup_probes;
	fo.sdk_socket = sdk_socket;
	if (!binding_id.empty() && !sdk_socket.empty())
		fo.sdk_peer_pid = target_pid;
	if (events_per_second > 0) {
		fo.events_per_second = std::min(fo.events_per_second, events_per_second);
	}
	fo.trigger_wait_ns = trigger_wait_ns;
	fo.trigger_p99_ns = trigger_p99_ns;
	fo.slo.step_ns = trigger_step_ns;
	fo.slo.ttft_ns = trigger_ttft_ns;
	fo.slo.tpot_ns = trigger_tpot_ns;
	fo.kill_file = kill_file;
	fo.validate();
	return fo;
}

ControlServer::ControlServer(ControlConfig cfg, std::string node, std::string spool_dir,
                             std::function<uint64_t()> base_spool_bytes, SessionFactory factory, log::Logger log,
                             policy::SessionResources resident, int transport_limit, ProcessVerifier verifier)
    : cfg_(std::move(cfg)),
      node_(std::move(node)),
      spool_dir_(std::move(spool_dir)),
      kill_file_(freeze_path(spool_dir_)),
      tokens_(cfg_.tokens),
      allow_mtls_(cfg_.http.tls.enabled && cfg_.http.tls.require_client_cert),
      base_spool_bytes_(std::move(base_spool_bytes)),
      factory_(std::move(factory)),
      log_(std::move(log)),
      resident_(resident),
      transport_limit_(transport_limit),
      verifier_(std::move(verifier)) {
	if (cfg_.multi_bindings) {
		cfg_.validate();
		probe_pool_ = std::make_shared<linux_source::ProbePool>();
		agent_instance_ = random_hex(16);
		if (!factory_ || !verifier_ || !(std::ifstream("/proc/sys/kernel/random/boot_id") >> boot_id_))
			throw Error("control: missing binding runtime or host identity");
	}
	if (!resident_.exceeds(cfg_.session_budget).empty())
		throw Error("resident causality exceeds control session budget");
}

ControlServer::~ControlServer() {
	close();
}

bool ControlServer::check_auth(const httplib::Request& req, httplib::Response& res) const {
	if (cfg_.allow_unauthenticated || (allow_mtls_ && tokens_.empty())) {
		return true;
	}
	if (req.get_header_value_count("Authorization") == 1) {
		if (auto tok = auth::bearer_token(req.get_header_value("Authorization"));
		    tok && tokens_.contains(*tok)) {
			return true;
		}
	}
	http::write_json(res, 401, R"({"error":"unauthorized"})");
	return false;
}

void ControlServer::validate_socket_path(const std::string& path) const {
	if (path.empty()) {
		return;
	}
	std::filesystem::path p(path);
	if (!p.is_absolute()) {
		throw Error("sdk_socket must be an absolute path");
	}
	for (const auto& part : p) {
		if (part == "..") {
			throw Error("sdk_socket must not contain parent traversal");
		}
	}
	const auto base = std::filesystem::path(cfg_.socket_dir).lexically_normal();
	const auto norm = p.lexically_normal();
	auto rel = norm.lexically_relative(base);
	if (rel.empty() || rel.native().starts_with("..")) {
		throw Error("sdk_socket must reside inside configured control.socket_dir");
	}
}

void ControlServer::audit(std::string_view operation, int status, std::string_view job) const {
	log_.info("agent control", {{"operation", operation}, {"status", status}, {"node", node_}, {"job_id", job}});
}

void ControlServer::routes(httplib::Server& srv) {
	register_binding_routes(srv);
	srv.Get("/api/v1/control/status", [this](const auto& req, auto& res) {
		if (check_auth(req, res)) {
			handle_status(req, res);
		}
	});
	srv.Put(R"(/api/v1/control/sessions/([A-Za-z0-9._-]+))", [this](const auto& req, auto& res) {
		const auto job = req.matches[1].str();
		if (check_auth(req, res))
			handle_put_session(req, res, job);
		audit("session_bind", res.status, job);
	});
	srv.Delete(R"(/api/v1/control/sessions/([A-Za-z0-9._-]+))", [this](const auto& req, auto& res) {
		const auto job = req.matches[1].str();
		if (check_auth(req, res))
			handle_delete_session(req, res, job);
		audit("session_unbind", res.status, job);
	});
	srv.Post("/api/v1/control/cai", [this](const auto& req, auto& res) {
		if (check_auth(req, res))
			handle_cai(req, res);
		else
			audit("cai_freeze", res.status);
	});
}

void ControlServer::run(std::stop_token st) {
	if (!cfg_.enabled()) {
		return;
	}
	srv_ = std::make_unique<http::Server>("agent-control", cfg_.http, log_);
	routes(srv_->server());
	std::jthread reaper([this](std::stop_token stop) {
		while (!stop.stop_requested()) {
			std::this_thread::sleep_for(500ms);
			expire_sessions();
		}
	});
	srv_->run(st);
}

void ControlServer::expire_sessions() {
	std::map<std::string, std::pair<uint32_t, uint64_t>> stale;
	std::map<std::string, std::shared_ptr<BindingLease>> revoked;
	{
		std::lock_guard lock(mu_);
		for (const auto& [job, entry] : sessions_)
			if (entry.lease)
				revoked.emplace(job, entry.lease);
			else if (entry.spec.process_birth)
				stale.emplace(job, std::pair{entry.spec.target_pid, entry.spec.process_birth});
	}
	std::erase_if(revoked, [](const auto& item) { return item.second->active(); });
	std::erase_if(stale, [](const auto& item) {
		const auto& [pid, birth] = item.second;
		return birth_ns("/proc/" + std::to_string(pid)) == birth;
	});
	std::map<std::string, Entry> expired;
	{
		std::lock_guard lock(mu_);
		const auto now = std::chrono::steady_clock::now();
		for (auto it = sessions_.begin(); it != sessions_.end();) {
			if (changing_.contains(it->first)) {
				++it;
				continue;
			}
			const auto dead = revoked.find(it->first);
			const auto old = stale.find(it->first);
			const auto& spec = it->second.spec;
			if ((dead != revoked.end() && it->second.lease == dead->second) ||
			    (old != stale.end() && old->second == std::pair{spec.target_pid, spec.process_birth}) ||
			    !it->second.session->healthy() ||
			    (!it->second.lease && !it->second.spec.binding_id.empty() && now >= it->second.expires)) {
				if (it->second.lease)
					it->second.lease->revoke();
				reserved_pids_.emplace(it->first, spec.target_pid);
				changing_.emplace(it->first, it->second.resources);
				expired.insert(sessions_.extract(it++));
			} else
				++it;
		}
	}
	for (auto& [id, entry] : expired) {
		SessionChange change{*this, id};
		entry.session->stop();
		entry.session.reset();
		audit("session_expire", 200, entry.spec.job_id);
	}
}

void ControlServer::close() noexcept {
	std::map<std::string, Entry> drained;
	{
		std::lock_guard lock(mu_);
		closed_ = true;
		for (auto& [_, entry] : sessions_)
			if (entry.lease)
				entry.lease->revoke();
		drained.swap(sessions_);
	}
	for (auto& [_, entry] : drained) {
		if (entry.session) {
			entry.session->stop();
		}
	}
}

bool ControlServer::adaptive_frozen() const {
	return freeze_state(kill_file_) != FreezeState::active;
}

bool ControlServer::ready() const {
	if (freeze_state(kill_file_) == FreezeState::unavailable)
		return false;
	std::lock_guard lock(mu_);
	return !closed_ &&
	       std::ranges::all_of(sessions_, [](const auto& entry) { return entry.second.session->ready(); });
}

size_t ControlServer::active_session_count() const {
	std::lock_guard lock(mu_);
	return sessions_.size();
}

policy::SessionResources ControlServer::committed_except(std::string_view job) const {
	auto total = resident_;
	for (const auto& [id, entry] : sessions_)
		if (id != job && !changing_.contains(id))
			total += entry.resources;
	for (const auto& [id, resources] : changing_)
		if (id != job)
			total += resources;
	return total;
}

void ControlServer::handle_status(const httplib::Request&, httplib::Response& res) {
	uint64_t total_spool = base_spool_bytes_ ? base_spool_bytes_() : 0;
	nlohmann::json active = nlohmann::json::array();
	policy::SessionResources used;
	uint64_t rejected;
	const auto state = freeze_state(kill_file_);
	if (state == FreezeState::unavailable || freeze_changing_.test())
		return http::write_json(res, 503, R"({"error":"freeze state unavailable"})");
	const bool frozen = state == FreezeState::frozen;
	{
		std::lock_guard lock(mu_);
		if (closed_ || !changing_.empty())
			return http::write_json(res, 503, R"({"error":"sessions changing"})");
		used = committed_except({});
		rejected = budget_rejections_;
		for (const auto& [id, e] : sessions_) {
			if (!e.session->ready())
				return http::write_json(res, 503, R"({"error":"session unavailable"})");
			const uint64_t sb = e.session->backlog_bytes();
			total_spool += sb;
			active.push_back({
			        {"job_id", e.spec.job_id},
			        {"target_pid", e.spec.target_pid},
			        {"adaptive", e.spec.adaptive},
			        {"cluster_tier", e.spec.cluster_tier},
			        {"allowed_probes", e.spec.allowed_probes},
			        {"sdk_socket", e.spec.sdk_socket},
			        {"spool_bytes", sb},
			});
		}
	}
	nlohmann::json out = {
	        {"node", node_},
	        {"adaptive_frozen", frozen},
	        {"spool_bytes", total_spool},
	        {"active_sessions", std::move(active)},
	        {"budget_rejections", rejected},
	        {"committed_events_per_second", used.events_per_second},
	};
	http::write_json(res, 200, out.dump());
}

SessionOptions ControlServer::parse_session(const nlohmann::json& j, DynamicSessionSpec& spec, bool multi) const {
	for (const auto* key : {"target_pid", "events_per_second", "trigger_wait_ns", "trigger_p99_ns",
	                        "trigger_step_ns", "trigger_ttft_ns", "trigger_tpot_ns"}) {
		if (!j.contains(key))
			continue;
		if (!j[key].is_number_unsigned() ||
		    ((std::string_view(key) == "target_pid" || std::string_view(key) == "events_per_second") &&
		     j[key].get<uint64_t>() > INT32_MAX))
			throw Error("invalid numeric session field");
	}
	spec.binding_id = j.value("binding_id", std::string{});
	spec.pod_uid = j.value("pod_uid", std::string{});
	spec.container_id = j.value("container_id", std::string{});
	spec.cluster_tier = j.value("cluster_tier", cfg_.default_cluster_tier);
	if (spec.cluster_tier.empty())
		spec.cluster_tier = cfg_.default_cluster_tier;
	spec.target_pid = j.value("target_pid", uint32_t{0});
	spec.linux_events = j.value("linux_events", true);
	spec.adaptive = j.value("adaptive", true);
	spec.auto_followups = j.value("auto_followups", false);
	spec.allowed_probes = j.value("allowed_probes", std::vector<std::string>{});
	spec.startup_probes = j.value("startup_probes", std::vector<std::string>{});
	spec.sdk_socket = j.value("sdk_socket", std::string{});
	spec.events_per_second = j.value("events_per_second", uint32_t{5000});
	spec.trigger_wait_ns = j.value("trigger_wait_ns", uint64_t{0});
	spec.trigger_p99_ns = j.value("trigger_p99_ns", uint64_t{0});
	spec.trigger_step_ns = j.value("trigger_step_ns", uint64_t{0});
	spec.trigger_ttft_ns = j.value("trigger_ttft_ns", uint64_t{0});
	spec.trigger_tpot_ns = j.value("trigger_tpot_ns", uint64_t{0});
	validate_socket_path(spec.sdk_socket);
	const auto file = multi ? std::format("events.{}.sock", spec.target_pid) : "events.sock";
	if (!spec.sdk_socket.empty() &&
	    (spec.sdk_socket.size() >= sizeof(sockaddr_un::sun_path) ||
	     spec.sdk_socket != (std::filesystem::path(cfg_.socket_dir) / spec.job_id / file).string()))
		throw Error("invalid job socket");
	for (const auto* probes : {&spec.allowed_probes, &spec.startup_probes})
		for (const auto& name : *probes)
			if (std::ranges::find(cfg_.allowed_probes, name) == cfg_.allowed_probes.end())
				throw Error("probe denied by local allowlist");
	SessionOptions fo{spec.to_fact_options(kill_file_)};
	fo.sdk_receive_batch = cfg_.sdk_receive_batch;
	fo.batch = cfg_.batch;
	fo.batch_bytes(transport_limit_);
	if (!multi && (cfg_.require_pod_identity || !spec.binding_id.empty() || !spec.pod_uid.empty() ||
	               !spec.container_id.empty()))
		spec.process_birth = verify_target(spec);
	return fo;
}

void ControlServer::prepare_socket(const DynamicSessionSpec& spec) const {
	if (!spec.sdk_socket.empty()) {
		const auto base = std::filesystem::path(cfg_.socket_dir);
		if (std::filesystem::is_symlink(base))
			throw Error("unsafe socket root");
		const auto dir = base / spec.job_id;
		std::filesystem::create_directories(dir);
		if (std::filesystem::is_symlink(dir))
			throw Error("unsafe socket directory");
	}
}

void ControlServer::handle_put_session(const httplib::Request& req, httplib::Response& res, const std::string& job_id) {
	if (!factory_) {
		http::write_json(res, 501, R"({"error":"dynamic causality sessions require grpc exporter"})");
		return;
	}
	DynamicSessionSpec spec;
	spec.job_id = job_id;
	SessionOptions fo;
	try {
		if (req.body.size() > 16384 || job_id == "." || job_id == ".." || job_id.size() > 128)
			throw Error("invalid session request");
		auto j = parse_flat_record(req.body);
		if (!j.is_object())
			throw Error("expected session object");
		fo = parse_session(j, spec, false);
	} catch (const std::exception&) {
		http::write_json(res, 400, R"({"error":"invalid session, target identity or probe policy"})");
		return;
	}

	const auto accepted = nlohmann::json{
	        {"job_id", job_id},
	        {"bound", true},
	        {"binding_id", spec.binding_id},
	        {"target_pid",
	         spec.target_pid}}.dump();
	const auto requested = policy::reservation(fo);
	std::unique_ptr<DynamicSession> old;
	{
		std::lock_guard lock(mu_);
		if (closed_)
			return http::write_json(res, 503, R"({"error":"shutting down"})");
		if (changing_.contains(job_id))
			return http::write_json(res, 409, R"({"error":"session changing"})");
		if (cfg_.multi_bindings &&
		    (std::ranges::any_of(sessions_,
		                         [&](const auto& item) {
			                         return item.first != job_id &&
			                                item.second.spec.target_pid == spec.target_pid;
		                         }) ||
		     std::ranges::any_of(reserved_pids_,
		                         [&](const auto& item) { return item.second == spec.target_pid; })))
			return http::write_json(res, 409, R"({"error":"process already bound"})");
		auto existing = sessions_.find(job_id);
		if (existing != sessions_.end()) {
			if (existing->second.spec.binding_id != spec.binding_id)
				return http::write_json(res, 409, R"({"error":"session owner conflict"})");
			if (existing->second.spec == spec && existing->second.session->healthy()) {
				existing->second.expires = std::chrono::steady_clock::now() + binding_ttl;
				return http::write_json(res, 200, accepted);
			}
		} else if (sessions_.size() + changing_.size() >= cfg_.max_sessions) {
			return http::write_json(res, 429, R"({"error":"max_sessions reached"})");
		}
		auto total = committed_except(job_id);
		total += requested;
		if (auto reason = total.exceeds(cfg_.session_budget); !reason.empty()) {
			++budget_rejections_;
			return http::write_json(
			        res, 429,
			        nlohmann::json{{"error", "session budget exceeded"}, {"resource", reason}}.dump());
		}
		const auto held = existing == sessions_.end() ? requested : requested.peak(existing->second.resources);
		changing_.emplace(job_id, held);
		reserved_pids_.emplace(job_id, spec.target_pid);
		if (existing != sessions_.end()) {
			old = std::move(existing->second.session);
			sessions_.erase(existing);
		}
	}
	SessionChange change{*this, job_id};
	if (old) {
		old->stop();
		old.reset();
	}
	try {
		prepare_socket(spec);
		auto created = factory_(fo);
		if (!created || !created->healthy() ||
		    (spec.process_birth && verify_target(spec) != spec.process_birth))
			throw Error("session failed startup");
		std::unique_lock lock(mu_);
		if (closed_) {
			lock.unlock();
			created->stop();
			return http::write_json(res, 503, R"({"error":"shutting down"})");
		}
		sessions_.emplace(job_id, Entry{std::move(spec), requested, std::move(created),
		                                std::chrono::steady_clock::now() + binding_ttl});
	} catch (const std::exception&) {
		log_.error("dynamic session startup failed");
		return http::write_json(res, 500, R"({"error":"session startup failed"})");
	}
	http::write_json(res, 200, accepted);
}

void ControlServer::handle_delete_session(const httplib::Request& req, httplib::Response& res,
                                          const std::string& job_id) {
	std::unique_ptr<DynamicSession> victim;
	{
		std::lock_guard lock(mu_);
		if (changing_.contains(job_id))
			return http::write_json(res, 409, R"({"error":"session changing"})");
		auto it = sessions_.find(job_id);
		if (it == sessions_.end())
			return http::write_json(res, 404, R"({"error":"session not found"})");
		if (req.get_header_value_count("If-Match") > 1 ||
		    it->second.spec.binding_id != req.get_header_value("If-Match"))
			return http::write_json(res, 412, R"({"error":"binding changed"})");
		changing_.emplace(job_id, it->second.resources);
		reserved_pids_.emplace(job_id, it->second.spec.target_pid);
		victim = std::move(it->second.session);
		sessions_.erase(it);
	}
	SessionChange change{*this, job_id};
	victim->stop();
	victim.reset();
	http::write_json(res, 200, nlohmann::json{{"job_id", job_id}, {"unbound", true}}.dump());
}

void ControlServer::handle_cai(const httplib::Request& req, httplib::Response& res) {
	const auto body = req.body.size() <= 256 ? parse_flat_record(req.body) : nlohmann::json{};
	if (body.size() != 1 || !body.contains("adaptive_frozen") || !body["adaptive_frozen"].is_boolean()) {
		audit("cai_freeze", 400);
		return http::write_json(res, 400, R"({"error":"expected adaptive_frozen boolean"})");
	}
	const bool frozen = body["adaptive_frozen"].get<bool>();
	const auto operation = frozen ? "cai_freeze" : "cai_unfreeze";
	auto update = [&] {
		if (freeze_changing_.test_and_set())
			return http::write_json(res, 409, R"({"error":"freeze change in progress"})");
		struct Reservation {
			std::atomic_flag& flag;
			~Reservation() { flag.clear(); }
		} reservation{freeze_changing_};
		{
			std::lock_guard lock(mu_);
			if (closed_)
				return http::write_json(res, 503, R"({"error":"shutting down"})");
		}
		if (!persist_freeze(spool_dir_, frozen))
			return http::write_json(res, 500, R"({"error":"cannot persist freeze state"})");
		uint64_t total_spool = base_spool_bytes_ ? base_spool_bytes_() : 0;
		size_t count;
		{
			std::lock_guard lock(mu_);
			count = sessions_.size();
			for (const auto& [_, entry] : sessions_)
				total_spool += entry.session->backlog_bytes();
		}
		http::write_json(res, 200,
		                 nlohmann::json{{"adaptive_frozen", frozen},
		                                {"active_session_count", count},
		                                {"spool_bytes", total_spool}}
		                         .dump());
	};
	update();
	audit(operation, res.status);
}

}  // namespace etrace::agent
