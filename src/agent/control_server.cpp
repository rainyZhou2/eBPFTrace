#include "agent/control_server.h"

#include <filesystem>
#include <format>
#include <fstream>
#include <nlohmann/json.hpp>
#include <thread>

#include "agent/policy/cluster_profile.h"

namespace etrace::agent {

namespace {

class FactRuntimeSession final : public DynamicSession {
public:
	FactRuntimeSession(const FactOptions& opts, const grpcexp::Options& transport, const std::string& host,
	                   const std::string& spool_dir, int64_t max_bytes, const backoff::Policy& retry, Deps deps)
	    : runtime_(opts, transport, host, spool_dir, max_bytes, retry, deps) {
		auto tok = stop_.get_token();
		threads_.emplace_back([this, tok] { runtime_.collect(tok); });
		threads_.emplace_back([this, tok] { runtime_.ship(tok); });
		if (!opts.sdk_socket.empty()) {
			threads_.emplace_back([this, tok] { runtime_.receive(tok); });
		}
		if (!opts.trusted_stall_socket.empty()) {
			threads_.emplace_back([this, tok] { runtime_.receive_stalls(tok); });
		}
		if (opts.adaptive) {
			threads_.emplace_back([this, tok] { runtime_.control(tok); });
		}
	}

	~FactRuntimeSession() override { stop(); }

	uint64_t backlog_bytes() const override { return runtime_.spool_bytes(); }

	void stop() noexcept override {
		if (stopped_.exchange(true)) {
			return;
		}
		stop_.request_stop();
		for (auto& t : threads_) {
			if (t.joinable()) {
				try {
					t.join();
				} catch (...) {
				}
			}
		}
		threads_.clear();
		try {
			runtime_.finish();
		} catch (...) {
		}
	}

private:
	FactRuntime runtime_;
	std::stop_source stop_;
	std::vector<std::jthread> threads_;
	std::atomic<bool> stopped_{false};
};

}  // namespace

void decode_fields(config::Fields& f, ControlConfig& c) {
	f("http", c.http)("tokens", c.tokens)("allow_unauthenticated", c.allow_unauthenticated)(
	        "max_sessions", c.max_sessions)("socket_dir", c.socket_dir);
}

void ControlConfig::validate() const {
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
	if (events_per_second > 0) {
		fo.events_per_second = events_per_second;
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
                             std::function<uint64_t()> base_spool_bytes, SessionFactory factory, log::Logger log)
    : cfg_(std::move(cfg)),
      node_(std::move(node)),
      spool_dir_(std::move(spool_dir)),
      kill_file_((std::filesystem::path(spool_dir_) / "cai-freeze.sentinel").lexically_normal().string()),
      tokens_(cfg_.tokens),
      allow_mtls_(cfg_.http.tls.enabled && cfg_.http.tls.require_client_cert),
      base_spool_bytes_(std::move(base_spool_bytes)),
      factory_(std::move(factory)),
      log_(std::move(log)) {
	std::error_code ec;
	frozen_ = std::filesystem::exists(kill_file_, ec) && !ec;
}

ControlServer::~ControlServer() {
	close();
}

SessionFactory ControlServer::make_runtime_factory(grpcexp::Options transport, std::string host, std::string spool_dir,
                                                   int64_t max_bytes, backoff::Policy retry, Deps deps) {
	return [=](const FactOptions& opts) -> std::unique_ptr<DynamicSession> {
		return std::make_unique<FactRuntimeSession>(opts, transport, host, spool_dir, max_bytes, retry, deps);
	};
}

bool ControlServer::check_auth(const httplib::Request& req, httplib::Response& res) const {
	if (cfg_.allow_unauthenticated || allow_mtls_) {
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

void ControlServer::routes(httplib::Server& srv) {
	srv.Get("/api/v1/control/status", [this](const auto& req, auto& res) {
		if (check_auth(req, res)) {
			handle_status(req, res);
		}
	});
	srv.Put(R"(/api/v1/control/sessions/([A-Za-z0-9._-]+))", [this](const auto& req, auto& res) {
		if (check_auth(req, res)) {
			handle_put_session(req, res, req.matches[1].str());
		}
	});
	srv.Delete(R"(/api/v1/control/sessions/([A-Za-z0-9._-]+))", [this](const auto& req, auto& res) {
		if (check_auth(req, res)) {
			handle_delete_session(req, res, req.matches[1].str());
		}
	});
	srv.Post("/api/v1/control/cai", [this](const auto& req, auto& res) {
		if (check_auth(req, res)) {
			handle_cai(req, res);
		}
	});
}

void ControlServer::run(std::stop_token st) {
	if (!cfg_.enabled()) {
		return;
	}
	srv_ = std::make_unique<http::Server>("agent-control", cfg_.http, log_);
	routes(srv_->server());
	srv_->run(st);
}

void ControlServer::close() noexcept {
	std::map<std::string, Entry> drained;
	{
		std::lock_guard lock(mu_);
		closed_ = true;
		drained.swap(sessions_);
	}
	for (auto& [_, entry] : drained) {
		if (entry.session) {
			entry.session->stop();
		}
	}
}

bool ControlServer::adaptive_frozen() const {
	std::lock_guard lock(mu_);
	return frozen_;
}

size_t ControlServer::active_session_count() const {
	std::lock_guard lock(mu_);
	return sessions_.size();
}

void ControlServer::handle_status(const httplib::Request&, httplib::Response& res) {
	uint64_t total_spool = base_spool_bytes_ ? base_spool_bytes_() : 0;
	nlohmann::json active = nlohmann::json::array();
	bool frozen = false;
	{
		std::lock_guard lock(mu_);
		frozen = frozen_;
		for (const auto& [id, e] : sessions_) {
			const uint64_t sb = e.session ? e.session->backlog_bytes() : 0;
			total_spool += sb;
			active.push_back({
			        {"job_id", id},
			        {"target_pid", e.spec.target_pid},
			        {"adaptive", e.spec.adaptive},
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
	};
	http::write_json(res, 200, out.dump());
}

void ControlServer::handle_put_session(const httplib::Request& req, httplib::Response& res, const std::string& job_id) {
	if (!factory_) {
		http::write_json(res, 501, R"({"error":"dynamic causality sessions require grpc exporter"})");
		return;
	}
	DynamicSessionSpec spec;
	spec.job_id = job_id;
	FactOptions fo;
	try {
		auto j = nlohmann::json::parse(req.body);
		spec.cluster_tier = j.value("cluster_tier", std::string("medium"));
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
		fo = spec.to_fact_options(kill_file_);
	} catch (const std::exception& e) {
		http::write_json(res, 400, nlohmann::json{{"error", e.what()}}.dump());
		return;
	}

	if (!spec.sdk_socket.empty()) {
		std::error_code ec;
		std::filesystem::create_directories(std::filesystem::path(spec.sdk_socket).parent_path(), ec);
	}

	std::unique_ptr<DynamicSession> old_session;
	{
		std::lock_guard lock(mu_);
		if (closed_) {
			http::write_json(res, 503, R"({"error":"shutting down"})");
			return;
		}
		auto existing = sessions_.find(job_id);
		if (existing == sessions_.end() && sessions_.size() >= cfg_.max_sessions) {
			http::write_json(res, 429, R"({"error":"max_sessions reached"})");
			return;
		}
		if (existing != sessions_.end()) {
			old_session = std::move(existing->second.session);
			sessions_.erase(existing);
		}
	}
	if (old_session) {
		old_session->stop();
	}

	std::unique_ptr<DynamicSession> created;
	try {
		created = factory_(fo);
	} catch (const std::exception& e) {
		http::write_json(res, 500, nlohmann::json{{"error", e.what()}}.dump());
		return;
	}

	{
		std::unique_lock lock(mu_);
		if (closed_ || sessions_.size() >= cfg_.max_sessions) {
			lock.unlock();
			if (created) {
				created->stop();
			}
			http::write_json(res, 503,
			                 R"({"error":"session rejected during concurrent shutdown or limit"})");
			return;
		}
		sessions_[job_id] = Entry{std::move(spec), std::move(created)};
	}
	http::write_json(res, 200, nlohmann::json{{"job_id", job_id}, {"bound", true}}.dump());
}

void ControlServer::handle_delete_session(const httplib::Request&, httplib::Response& res, const std::string& job_id) {
	std::unique_ptr<DynamicSession> victim;
	{
		std::lock_guard lock(mu_);
		auto it = sessions_.find(job_id);
		if (it == sessions_.end()) {
			http::write_json(res, 404, R"({"error":"session not found"})");
			return;
		}
		victim = std::move(it->second.session);
		sessions_.erase(it);
	}
	if (victim) {
		victim->stop();
	}
	http::write_json(res, 200, nlohmann::json{{"job_id", job_id}, {"unbound", true}}.dump());
}

void ControlServer::handle_cai(const httplib::Request& req, httplib::Response& res) {
	bool want_frozen = false;
	try {
		auto j = nlohmann::json::parse(req.body);
		if (!j.contains("adaptive_frozen") || !j["adaptive_frozen"].is_boolean()) {
			throw Error("adaptive_frozen boolean is required");
		}
		want_frozen = j["adaptive_frozen"].get<bool>();
	} catch (const std::exception& e) {
		http::write_json(res, 400, nlohmann::json{{"error", e.what()}}.dump());
		return;
	}

	uint64_t total_spool = base_spool_bytes_ ? base_spool_bytes_() : 0;
	size_t count = 0;
	{
		std::lock_guard lock(mu_);
		std::error_code ec;
		if (want_frozen) {
			std::filesystem::create_directories(std::filesystem::path(kill_file_).parent_path(), ec);
			std::ofstream out(kill_file_, std::ios::binary | std::ios::trunc);
			out << "frozen\n";
			out.flush();
			if (!out) {
				http::write_json(res, 500, R"({"error":"failed to write cai freeze sentinel"})");
				return;
			}
		} else {
			std::filesystem::remove(kill_file_, ec);
		}
		frozen_ = want_frozen;
		count = sessions_.size();
		for (const auto& [_, e] : sessions_) {
			if (e.session) {
				total_spool += e.session->backlog_bytes();
			}
		}
	}
	http::write_json(
	        res, 200,
	        nlohmann::json{
	                {"adaptive_frozen", want_frozen}, {"active_session_count", count}, {"spool_bytes", total_spool}}
	                .dump());
}

}  // namespace etrace::agent
