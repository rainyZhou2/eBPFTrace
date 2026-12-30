#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <string>
#include <string_view>

namespace etrace::agent {

inline constexpr auto binding_ttl = std::chrono::seconds{90};
inline constexpr size_t binding_set_limit = 64;
inline constexpr size_t binding_bytes_limit = 256 * 1024;

struct BindingIdentity {
	std::string tenant, cluster_uid, job_id, attempt_id, controller_uid, node_uid, pod_uid, container_id;
	uint32_t target_pid;
	uint64_t process_birth, pid_namespace;

	std::string digest() const;
};

using ProcessCheck = std::function<bool()>;
using ProcessVerifier = std::function<ProcessCheck(const BindingIdentity&)>;
ProcessCheck verify_process(const BindingIdentity& identity);
bool valid_binding_name(std::string_view name);

class BindingLease {
public:
	using Clock = std::chrono::steady_clock;
	explicit BindingLease(ProcessCheck check);
	bool verified() const;
	bool active();
	void activate();
	bool renew(Clock::time_point now);
	void revoke();
	unsigned remaining(Clock::time_point now) const;

private:
	ProcessCheck check_;
	std::atomic<Clock::time_point> deadline_{};
};

enum class BindingCommand { bind, renew, unbind };

struct BindingFence {
	std::string controller_uid;
	uint64_t generation, request;
	BindingCommand command;
};

}  // namespace etrace::agent
