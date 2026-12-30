#include "agent/bindings.h"

#include <fcntl.h>
#include <linux/magic.h>
#include <poll.h>
#include <sys/stat.h>
#include <sys/statfs.h>
#include <sys/syscall.h>
#include <unistd.h>
#include <algorithm>
#include <array>
#include <charconv>
#include <filesystem>
#include <fstream>
#include <nlohmann/json.hpp>

#include "agent/control_server.h"
#include "agent/source/linux/source.h"
#include "agent/source/process_scope.h"
#include "platform/digest.h"
#include "platform/hex.h"

namespace etrace::agent {
namespace {
using Json = nlohmann::json;
using Clock = BindingLease::Clock;
constexpr size_t max_fences = 65536;

class Descriptor {
public:
	explicit Descriptor(int fd) : fd_(fd) {
		if (fd_ < 0)
			throw Error("cannot pin process identity");
	}
	~Descriptor() { ::close(fd_); }
	Descriptor(const Descriptor&) = delete;
	Descriptor& operator=(const Descriptor&) = delete;
	int get() const { return fd_; }

private:
	int fd_;
};

std::string cgroup_path(const std::string& proc, const BindingIdentity& identity) {
	std::ifstream file(proc + "/cgroup");
	std::string text;
	if (!std::getline(file, text) || file.peek() != EOF || text.size() > 4096 ||
	    !matches_pod_cgroup(text, identity.pod_uid, identity.container_id))
		throw Error("invalid unified cgroup");
	const std::filesystem::path path(text.substr(3));
	const auto runtime = identity.container_id.substr(0, identity.container_id.find("://"));
	const auto prefix = runtime == "containerd" ? "cri-containerd-" : runtime == "cri-o" ? "crio-" : "docker-";
	const auto leaf = path.filename().string();
	if (leaf.ends_with(".scope") && !leaf.starts_with(prefix))
		throw Error("container runtime mismatch");
	if (!path.is_absolute() || path.lexically_normal() != path || path == "/")
		throw Error("invalid cgroup path");
	return text;
}

class ProcessWitness {
public:
	explicit ProcessWitness(const BindingIdentity& identity)
	    : pid_(static_cast<int>(::syscall(SYS_pidfd_open, identity.target_pid, 0))),
	      proc_("/proc/" + std::to_string(identity.target_pid)),
	      cgroup_(cgroup_path(proc_, identity)),
	      directory_(::open(("/sys/fs/cgroup" + cgroup_.substr(3)).c_str(),
	                        O_DIRECTORY | O_NOFOLLOW | O_RDONLY | O_CLOEXEC)),
	      membership_(::open((proc_ + "/cgroup").c_str(), O_RDONLY | O_CLOEXEC)),
	      maps_(::open((proc_ + "/maps").c_str(), O_RDONLY | O_CLOEXEC)) {
		struct stat info{};
		struct statfs fs{};
		if (::fstatfs(directory_.get(), &fs) || fs.f_type != CGROUP2_SUPER_MAGIC ||
		    ::stat((proc_ + "/ns/pid").c_str(), &info) || info.st_ino != identity.pid_namespace ||
		    birth_ns(proc_) != identity.process_birth || !valid())
			throw Error("target identity mismatch");
	}

	bool valid() const {
		pollfd process{pid_.get(), POLLIN, 0};
		std::array<char, 4098> data;
		struct stat info{};
		// The retained maps descriptor references the original mm even after a same-binary exec.
		char first;
		return ::poll(&process, 1, 0) == 0 && ::pread(maps_.get(), &first, 1, 0) == 1 &&
		       ::fstat(directory_.get(), &info) == 0 && info.st_nlink != 0 &&
		       ::pread(membership_.get(), data.data(), data.size(), 0) ==
		               static_cast<ssize_t>(cgroup_.size() + 1) &&
		       std::string_view(data.data(), cgroup_.size()) == cgroup_ && data[cgroup_.size()] == '\n';
	}

private:
	Descriptor pid_;
	std::string proc_, cgroup_;
	Descriptor directory_, membership_, maps_;
};
Json parse_set(std::string_view text) {
	using Event = Json::parse_event_t;
	size_t keys = 0;
	auto inspect = [&](int depth, Event event, Json& value) {
		if (depth > 4 || (event == Event::object_start && depth != 0 && depth != 2) ||
		    (event == Event::array_start && depth != 1 && depth != 3))
			throw Error("nested binding set");
		if (event == Event::key)
			++keys;
		if (event == Event::object_end) {
			if (keys < value.size())
				throw Error("invalid binding object");
			keys -= value.size();
		}
		return true;
	};
	auto request = Json::parse(text, inspect, false);
	if (keys || !request.is_object() || request.size() != 2 || !request.contains("agent_instance") ||
	    !request.at("agent_instance").is_string() || !request.contains("entries") ||
	    !request.at("entries").is_array() || request.at("entries").empty() ||
	    request.at("entries").size() > binding_set_limit)
		throw Error("invalid binding envelope");
	return request;
}

uint64_t positive(const Json& item, const char* key) {
	const auto& field = item.at(key);
	if (!field.is_number_unsigned() || field.get<uint64_t>() == 0 || field.get<uint64_t>() > INT64_MAX)
		throw Error("invalid positive integer");
	return field.get<uint64_t>();
}

uint64_t request_sequence(const std::string& request) {
	uint64_t value{};
	const auto* end = request.data() + request.size();
	auto [last, error] = std::from_chars(request.data(), end, value);
	if (error != std::errc{} || last != end || !value || request.front() == '0')
		throw Error("invalid binding request ID");
	return value;
}

BindingIdentity identity_for(const Json& item, const ControlConfig& cfg, const std::string& controller) {
	const auto pid = positive(item, "target_pid");
	if (pid > INT32_MAX || item.at("tenant") != cfg.tenant || item.at("cluster_uid") != cfg.cluster_uid ||
	    item.at("node_uid") != cfg.node_uid)
		throw Error("invalid binding scope");
	BindingIdentity identity{cfg.tenant,
	                         cfg.cluster_uid,
	                         item.at("job_id").get<std::string>(),
	                         item.at("attempt_id").get<std::string>(),
	                         controller,
	                         cfg.node_uid,
	                         item.at("pod_uid").get<std::string>(),
	                         item.at("container_id").get<std::string>(),
	                         static_cast<uint32_t>(pid),
	                         positive(item, "process_birth"),
	                         positive(item, "pid_namespace")};
	if (!valid_binding_name(identity.job_id) || !valid_binding_name(identity.attempt_id) ||
	    !valid_binding_name(identity.pod_uid) || identity.container_id.size() > 128 ||
	    !(identity.container_id.starts_with("containerd://") || identity.container_id.starts_with("cri-o://") ||
	      identity.container_id.starts_with("docker://")) ||
	    !is_lower_hex(std::string_view(identity.container_id).substr(identity.container_id.find("://") + 3), 64) ||
	    item.at("binding_id") != identity.digest())
		throw Error("invalid binding identity");
	return identity;
}

}  // namespace

bool valid_binding_name(std::string_view name) {
	return !name.empty() && name.size() <= 128 && name != "." && name != ".." &&
	       name.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.-") ==
	               std::string_view::npos;
}

std::string BindingIdentity::digest() const {
	return sha256_hex(
	        Json::array({tenant, cluster_uid, job_id, attempt_id, controller_uid, node_uid, pod_uid, container_id,
	                     std::to_string(target_pid), std::to_string(process_birth), std::to_string(pid_namespace)})
	                .dump());
}

ProcessCheck verify_process(const BindingIdentity& identity) {
	auto witness = std::make_shared<ProcessWitness>(identity);
	return [witness = std::move(witness)] { return witness->valid(); };
}

BindingLease::BindingLease(ProcessCheck check) : check_(std::move(check)) {}
bool BindingLease::verified() const {
	return check_ && check_();
}
bool BindingLease::active() {
	if (deadline_.load() <= Clock::now())
		return false;
	if (!verified()) {
		revoke();
		return false;
	}
	return deadline_.load() > Clock::now();
}
void BindingLease::activate() {
	deadline_.store(Clock::now() + binding_ttl);
}
bool BindingLease::renew(Clock::time_point now) {
	auto old = deadline_.load();
	return old > now && deadline_.compare_exchange_strong(old, now + binding_ttl);
}
void BindingLease::revoke() {
	deadline_.store(Clock::time_point{});
}
unsigned BindingLease::remaining(Clock::time_point now) const {
	auto until = deadline_.load();
	return until <= now ? 0 : static_cast<unsigned>(std::chrono::ceil<std::chrono::seconds>(until - now).count());
}

void ControlServer::register_binding_routes(httplib::Server& server) {
	if (cfg_.multi_bindings)
		server.set_payload_max_length(binding_bytes_limit);
	server.Get("/api/v2/control/status", [this](const auto& req, auto& res) {
		if (!check_auth(req, res))
			return;
		if (!cfg_.multi_bindings)
			return http::write_json(res, 501, R"({"error":"binding_sets_v2_disabled"})");
		const auto& budget = cfg_.session_budget;
		auto effective = Json::array({cfg_.tenant, cfg_.cluster_uid, cfg_.node_uid, cfg_.max_sessions,
		                              cfg_.allowed_probes, cfg_.socket_dir, cfg_.default_cluster_tier,
		                              cfg_.sdk_receive_batch, cfg_.batch.max_events, cfg_.batch.max_bytes,
		                              cfg_.batch.max_delay.count(), budget.events_per_second,
		                              budget.export_bytes_per_second, budget.rss_bytes, budget.map_bytes,
		                              budget.cpu_millis, budget.bpf_cpu_millis});
		const auto& activation = cfg_.activation;
		if (activation.recovery_bytes_per_second || activation.permit_topology_version)
			effective.push_back({activation.recovery_bytes_per_second, activation.permit_scope_digest});
		const auto digest = sha256_hex(effective.dump());
		Json response{{"node", node_},
		              {"node_uid", cfg_.node_uid},
		              {"agent_instance", agent_instance_},
		              {"boot_id", boot_id_},
		              {"binding_modes", {"multi"}},
		              {"supported_features", {"binding_sets_v2", "shared_linux_targets"}},
		              {"shared_linux_targets", probe_pool_->subscribers()},
		              {"effective_limits",
		               {{"max_entries", binding_set_limit},
		                {"max_request_bytes", binding_bytes_limit},
		                {"lease_seconds", binding_ttl.count()}}},
		              {"config_digest", digest},
		              {"reason_codes", Json::array()}};
		if (activation.recovery_bytes_per_second) {
			response["supported_features"].push_back("recovery_lanes");
			response["effective_limits"]["recovery_bytes_per_second"] =
			        activation.recovery_bytes_per_second;
		}
		if (activation.permit_topology_version) {
			response["supported_features"].push_back("plan_permits_required");
			response["effective_limits"]["permit_topology_version"] = activation.permit_topology_version;
			response["permit_scope_digest"] = activation.permit_scope_digest;
		}
		{
			std::lock_guard lock(mu_);
			if (closed_)
				return http::write_json(res, 503, R"({"error":"shutting down"})");
			response["binding_fences"] = fences_.size();
			response["binding_fence_limit"] = max_fences;
			response["budget_rejections"] = budget_rejections_;
		}
		http::write_json(res, 200, response.dump());
	});
	auto route = [&](const std::string& operation, BindingCommand command) {
		server.Post("/api/v2/control/" + operation, [this, operation, command](const auto& req, auto& res) {
			if (check_auth(req, res))
				handle_bindings(command, req, res);
			audit(operation, res.status);
		});
	};
	route("bind", BindingCommand::bind);
	route("renew", BindingCommand::renew);
	route("unbind", BindingCommand::unbind);
}

void ControlServer::handle_bindings(BindingCommand command, const httplib::Request& req, httplib::Response& res) {
	if (!cfg_.multi_bindings)
		return http::write_json(res, 501, R"({"error":"binding_sets_v2_disabled"})");
	if (req.body.size() > binding_bytes_limit)
		return http::write_json(res, 413, R"({"error":"binding set too large"})");
	Json request;
	try {
		request = parse_set(req.body);
	} catch (const std::exception&) {
		return http::write_json(res, 400, R"({"error":"invalid binding set"})");
	}
	if (request.at("agent_instance") != agent_instance_)
		return http::write_json(res, 409, R"({"error":"agent instance changed"})");
	const auto deadline = Clock::now() + 5s;
	Json replies = Json::array();
	for (const auto& item : request.at("entries")) {
		Json receipt{{"status", "ERROR"}, {"remaining_seconds", 0}};
		try {
			for (const auto* key : {"binding_id", "generation", "request_id"})
				receipt[key] = item.at(key);
			if (Clock::now() >= deadline)
				receipt["error"] = "deadline";
			else
				update_binding(command, item, receipt);
		} catch (const std::exception&) {
			receipt["error"] = "invalid_request";
		}
		replies.push_back(std::move(receipt));
	}
	http::write_json(res, 200, Json{{"entries", std::move(replies)}}.dump());
}

void ControlServer::update_binding(BindingCommand command, const Json& item, Json& receipt) {
	const auto id = item.at("binding_id").get<std::string>();
	const auto owner = item.at("controller_uid").get<std::string>();
	const auto generation = positive(item, "generation");
	const auto request = request_sequence(item.at("request_id").get<std::string>());
	if (!is_lower_hex(id, 64) || !valid_binding_name(owner) ||
	    (command != BindingCommand::bind && item.size() != 4))
		throw Error("invalid binding request");
	auto reject = [&](std::string_view code) { receipt["error"] = code; };
	auto complete = [&](unsigned seconds) {
		receipt["status"] = seconds ? "ACTIVE" : "CLOSED";
		receipt["remaining_seconds"] = seconds;
	};
	const auto key = "v2/" + id;
	DynamicSessionSpec spec;
	SessionOptions options;
	BindingIdentity identity{};
	if (command == BindingCommand::bind) {
		identity = identity_for(item, cfg_, owner);
		spec.job_id = identity.job_id;
		spec.process_birth = identity.process_birth;
		options = parse_session(item, spec, true);
		options.binding_id = id;
		options.generation = generation;
		options.attempt_id = identity.attempt_id;
		options.process_birth = identity.process_birth;
		if (!options.linux_events && options.sdk_socket.empty())
			return reject("source_required");
		if (options.linux_events && linux_source::ProbePool::compatible(
		                                    options.adaptive ? options.allowed_probes : options.startup_probes))
			options.probe_pool = probe_pool_;
		options.partition = sha256_hex(boot_id_ + "/" + id);
	}
	std::shared_ptr<BindingLease> lease;
	{
		std::lock_guard lock(mu_);
		if (auto entry = sessions_.find(key); entry != sessions_.end())
			lease = entry->second.lease;
	}
	const bool live = lease && lease->active();
	const BindingFence next{owner, generation, request, command};
	std::unique_ptr<DynamicSession> retiring;
	policy::SessionResources resources;
	{
		std::lock_guard lock(mu_);
		if (closed_)
			return reject("shutting_down");
		if (changing_.contains(key))
			return reject("busy");
		auto current = sessions_.find(key);
		if ((current != sessions_.end() ? current->second.lease : nullptr) != lease)
			return reject("busy");
		const auto fence = fences_.find(key);
		bool duplicate = false;
		if (fence != fences_.end()) {
			const auto& prior = fence->second;
			if (prior.controller_uid != owner || generation < prior.generation ||
			    (lease && generation != prior.generation))
				return reject("generation_conflict");
			if (generation == prior.generation) {
				duplicate = prior.request == request;
				if (request < prior.request || (duplicate && prior.command != command))
					return reject("request_conflict");
				if (!lease)
					return complete(0);
			}
		} else if (fences_.size() >= max_fences)
			return reject("fence_limit");
		if (!lease && command != BindingCommand::bind) {
			fences_.insert_or_assign(key, next);
			return complete(0);
		}
		if (lease) {
			auto& entry = current->second;
			if (command == BindingCommand::bind && spec != entry.spec)
				return reject("policy_conflict");
			const auto now = Clock::now();
			if (command != BindingCommand::unbind && live && entry.session->healthy() &&
			    lease->remaining(now)) {
				if (!entry.session->ready())
					return reject("not_ready");
				if (!duplicate) {
					if (command == BindingCommand::renew && !lease->renew(now))
						return reject("expired");
					fence->second = next;
				}
				return complete(lease->remaining(now));
			}
			lease->revoke();
			fence->second = next;
			reserved_pids_.emplace(key, entry.spec.target_pid);
			changing_.emplace(key, entry.resources);
			retiring = std::move(entry.session);
			sessions_.erase(current);
		} else {
			if (sessions_.size() + changing_.size() >= cfg_.max_sessions)
				return reject("session_limit");
			auto same_pid = [&](const auto& p) { return p.second.spec.target_pid == spec.target_pid; };
			if (std::ranges::any_of(sessions_, same_pid) ||
			    std::ranges::any_of(reserved_pids_,
			                        [&](const auto& p) { return p.second == spec.target_pid; }))
				return reject("process_busy");
			resources = policy::reservation(options);
			auto total = committed_except(key);
			total += resources;
			if (!total.exceeds(cfg_.session_budget).empty()) {
				++budget_rejections_;
				return reject("session_budget");
			}
			changing_.emplace(key, resources);
			reserved_pids_.emplace(key, spec.target_pid);
		}
	}
	SessionChange change{*this, key};
	if (retiring) {
		retiring->stop();
		retiring.reset();
		return complete(0);
	}
	try {
		options.lease = std::make_shared<BindingLease>(verifier_(identity));
		if (!options.lease->verified())
			return reject("target_identity");
	} catch (const std::exception&) {
		return reject("target_identity");
	}
	try {
		prepare_socket(spec);
		auto created = factory_(options);
		if (!created)
			return reject("startup_failed");
		if (!created->ready() || !options.lease->verified()) {
			created->stop();
			return reject("verification_failed");
		}
		std::unique_lock lock(mu_);
		if (closed_) {
			lock.unlock();
			created->stop();
			return reject("shutting_down");
		}
		fences_.insert_or_assign(key, next);
		sessions_.emplace(key, Entry{std::move(spec), resources, std::move(created), {}, options.lease});
		options.lease->activate();
		complete(binding_ttl.count());
	} catch (const std::exception&) {
		log_.error("binding startup failed", {{"binding", id}});
		reject("startup_failed");
	}
}

}  // namespace etrace::agent
