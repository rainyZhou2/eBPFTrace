#pragma once
#include <map>
#include <string>
#include <string_view>
#include "core/causality/facts.h"

namespace etrace::agent {
bool matches_pod_cgroup(std::string_view cgroup, std::string_view pod_uid, std::string_view container_id);
uint64_t birth_ns(const std::string& dir);
uint32_t namespace_id(const std::string& dir);
bool read_process_scope(const std::string& dir, const std::string& boot, const std::string& host, uint32_t pid,
                        causality::v1::ExecutionScope& scope);

class HostScopes {
public:
	explicit HostScopes(std::string root);
	[[nodiscard]] bool bind(causality::v1::Event& event);

private:
	std::string root_, boot_;
	std::map<std::pair<std::string, uint64_t>, causality::v1::ExecutionScope> threads_;
};
}  // namespace etrace::agent
