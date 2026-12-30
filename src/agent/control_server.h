#pragma once

#include <httplib.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <stop_token>
#include <string>
#include <string_view>
#include <vector>

#include <nlohmann/json_fwd.hpp>

#include "agent/bindings.h"
#include "agent/fact_options.h"
#include "agent/policy/activation_permit.h"
#include "agent/policy/session_budget.h"
#include "platform/auth.h"
#include "platform/config.h"
#include "platform/http.h"
#include "platform/log.h"

namespace etrace::backoff {
struct Policy;
}

namespace etrace::agent {

struct Deps;
namespace linux_source {
class ProbePool;
}
namespace grpcexp {
struct Options;
}

struct ControlConfig {
	http::ServerConfig http;
	std::vector<std::string> tokens;
	bool allow_unauthenticated = false;
	bool require_pod_identity = false;
	bool multi_bindings = false;
	std::string tenant, cluster_uid, node_uid;
	std::vector<std::string> allowed_probes;
	uint32_t max_sessions = 16;
	uint32_t sdk_receive_batch = 1;
	FactBatchPolicy batch;
	std::string default_cluster_tier = "medium";
	policy::SessionResources session_budget;
	std::string socket_dir = "/var/run/etrace/jobs";
	// Effective runtime values are supplied only by the composition root.
	struct {
		uint64_t recovery_bytes_per_second = 0;
		int64_t permit_topology_version = 0;
		std::string permit_scope_digest;
	} activation;

	ControlConfig() { http.listen.clear(); }
	bool enabled() const noexcept { return !http.listen.empty(); }
	void validate() const;
};

void decode_fields(config::Fields& f, ControlConfig& c);

struct DynamicSessionSpec {
	std::string job_id;
	std::string binding_id, pod_uid, container_id;
	uint64_t process_birth = 0;
	bool operator==(const DynamicSessionSpec&) const = default;
	std::string cluster_tier = "medium";
	uint32_t target_pid = 0;
	bool linux_events = true;
	bool adaptive = true;
	bool auto_followups = false;
	std::vector<std::string> allowed_probes;
	std::vector<std::string> startup_probes;
	std::string sdk_socket;
	uint32_t events_per_second = 5000;
	uint64_t trigger_wait_ns = 0;
	uint64_t trigger_p99_ns = 0;
	uint64_t trigger_step_ns = 0;
	uint64_t trigger_ttft_ns = 0;
	uint64_t trigger_tpot_ns = 0;

	FactOptions to_fact_options(const std::string& kill_file) const;
};

class DynamicSession {
public:
	virtual ~DynamicSession() = default;
	virtual uint64_t backlog_bytes() const = 0;
	virtual bool healthy() const { return true; }
	virtual bool ready() const { return healthy(); }
	virtual void stop() noexcept = 0;
};

struct SessionOptions : FactOptions {
	std::string partition;
	std::string binding_id, attempt_id;
	uint64_t generation = 0, process_birth = 0;
	std::shared_ptr<BindingLease> lease;
	std::shared_ptr<linux_source::ProbePool> probe_pool;
};

using PermitFactory = std::function<std::unique_ptr<policy::ActivationPermit>(const SessionOptions&)>;
using SessionFactory = std::function<std::unique_ptr<DynamicSession>(const SessionOptions&)>;

// ControlServer exposes an authenticated node-local control plane for
// etrace-operator to bind/unbind job-scoped causality probe sessions
// (CausalityPolicy) and freeze CAI / inspect spool drain during safe rollbacks
// (ETraceCluster).
class ControlServer {
public:
	ControlServer(ControlConfig cfg, std::string node, std::string spool_dir,
	              std::function<uint64_t()> base_spool_bytes, SessionFactory factory, log::Logger log,
	              policy::SessionResources resident = {},
	              int transport_limit = FactPipelineConfig::default_batch_bytes,
	              ProcessVerifier verifier = verify_process);
	~ControlServer();

	void routes(httplib::Server& srv);
	void run(std::stop_token st);
	void close() noexcept;

	std::string kill_file_path() const { return kill_file_; }
	bool adaptive_frozen() const;
	bool ready() const;
	size_t active_session_count() const;

	static SessionFactory make_runtime_factory(grpcexp::Options transport, std::string host, std::string spool_dir,
	                                           int64_t max_bytes, backoff::Policy retry, Deps deps,
	                                           PermitFactory permits = {});

private:
	struct SessionChange {
		ControlServer& owner;
		const std::string& key;
		~SessionChange();
	};
	struct Entry {
		DynamicSessionSpec spec;
		policy::SessionResources resources;
		std::unique_ptr<DynamicSession> session;
		std::chrono::steady_clock::time_point expires;
		std::shared_ptr<BindingLease> lease;
	};

	policy::SessionResources committed_except(std::string_view job) const;
	void expire_sessions();
	void register_binding_routes(httplib::Server& server);
	void handle_bindings(BindingCommand command, const httplib::Request& req, httplib::Response& res);
	void update_binding(BindingCommand command, const nlohmann::json& item, nlohmann::json& receipt);
	SessionOptions parse_session(const nlohmann::json& j, DynamicSessionSpec& spec, bool multi) const;
	void prepare_socket(const DynamicSessionSpec& spec) const;
	void audit(std::string_view operation, int status, std::string_view job = {}) const;
	bool check_auth(const httplib::Request& req, httplib::Response& res) const;
	void validate_socket_path(const std::string& path) const;

	void handle_status(const httplib::Request& req, httplib::Response& res);
	void handle_put_session(const httplib::Request& req, httplib::Response& res, const std::string& job_id);
	void handle_delete_session(const httplib::Request& req, httplib::Response& res, const std::string& job_id);
	void handle_cai(const httplib::Request& req, httplib::Response& res);

	ControlConfig cfg_;
	std::string node_;
	std::string spool_dir_;
	std::string kill_file_;
	auth::TokenSet tokens_;
	bool allow_mtls_ = false;
	std::function<uint64_t()> base_spool_bytes_;
	SessionFactory factory_;
	log::Logger log_;
	std::unique_ptr<http::Server> srv_;

	mutable std::mutex mu_;
	std::atomic_flag freeze_changing_{};
	bool closed_ = false;
	std::map<std::string, Entry> sessions_;
	policy::SessionResources resident_;
	int transport_limit_;
	std::map<std::string, policy::SessionResources> changing_;
	uint64_t budget_rejections_ = 0;
	ProcessVerifier verifier_;
	std::shared_ptr<linux_source::ProbePool> probe_pool_;
	std::string agent_instance_, boot_id_;
	std::map<std::string, BindingFence> fences_;
	std::map<std::string, uint32_t> reserved_pids_;
};

}  // namespace etrace::agent
