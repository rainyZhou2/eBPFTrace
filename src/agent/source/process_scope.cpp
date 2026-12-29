#include "agent/source/process_scope.h"
#include <sys/stat.h>
#include <unistd.h>
#include <algorithm>
#include <charconv>
#include <fstream>
#include <sstream>

namespace etrace::agent {
bool matches_pod_cgroup(std::string_view cgroup, std::string_view pod_uid, std::string_view container_id) {
	const auto sep = container_id.find("://");
	if (sep == std::string_view::npos || pod_uid.size() != 36 ||
	    pod_uid.find_first_not_of("0123456789abcdef-") != std::string_view::npos)
		return false;
	const auto id = container_id.substr(sep + 3);
	if (id.size() != 64 || id.find_first_not_of("0123456789abcdef") != std::string_view::npos)
		return false;
	const auto uid = std::string(pod_uid);
	auto escaped = uid;
	std::ranges::replace(escaped, '-', '_');
	std::istringstream lines{std::string(cgroup)};
	std::string line;
	while (std::getline(lines, line)) {
		if (!line.starts_with("0::/"))
			continue;
		auto pos = line.rfind('/');
		const auto parent = line.substr(0, pos);
		if (!parent.ends_with("/pod" + uid) && !parent.ends_with("-pod" + escaped + ".slice"))
			continue;
		auto leaf = line.substr(pos + 1);
		return leaf == id || leaf == "cri-containerd-" + std::string(id) + ".scope" ||
		       leaf == "crio-" + std::string(id) + ".scope" || leaf == "docker-" + std::string(id) + ".scope";
	}
	return false;
}

uint64_t birth_ns(const std::string& dir) {
	std::ifstream stream(dir + "/stat");
	std::string line;
	if (!std::getline(stream, line))
		return 0;
	const auto end = line.rfind(')');
	if (end == std::string::npos)
		return 0;
	std::istringstream fields(line.substr(end + 1));
	for (int i = 3; i < 22; ++i)
		if (!(fields >> line))
			return 0;
	uint64_t ticks = 0;
	const long hz = ::sysconf(_SC_CLK_TCK);
	if (!(fields >> ticks) || hz <= 0 || ticks / hz > UINT64_MAX / 1000000000ULL)
		return 0;
	return (ticks / hz) * 1000000000ULL + (ticks % hz) * 1000000000ULL / hz;
}
uint32_t namespace_id(const std::string& dir) {
	std::ifstream stream(dir + "/status");
	std::string line;
	while (std::getline(stream, line)) {
		if (!line.starts_with("NSpid:"))
			continue;
		std::istringstream fields(line.substr(6));
		uint32_t value = 0, id = 0;
		while (fields >> id)
			value = id;
		return value;
	}
	return 0;
}

bool read_process_scope(const std::string& dir, const std::string& boot, const std::string& host, uint32_t pid,
                        causality::v1::ExecutionScope& scope) {
	const auto generation = birth_ns(dir);
	const auto local = namespace_id(dir);
	struct stat info{};
	if (boot.empty() || host.empty() || !pid || !generation || !local || ::stat((dir + "/ns/pid").c_str(), &info) ||
	    !info.st_ino || birth_ns(dir) != generation)
		return false;
	scope.set_host_boot_id(boot);
	scope.set_host_tgid(pid);
	scope.set_namespace_tgid(local);
	scope.set_pid_namespace(info.st_ino);
	auto* process = scope.mutable_process();
	process->set_kind("process");
	process->set_scope(host);
	process->set_opaque_id(boot + ":" + std::to_string(pid));
	process->set_generation(generation);
	return true;
}

HostScopes::HostScopes(std::string root) : root_(std::move(root)) {
	std::ifstream(root_ + "/sys/kernel/random/boot_id") >> boot_;
}

bool HostScopes::bind(causality::v1::Event& event) {
	event.clear_execution_scope();
	const auto& actor = event.actor();
	if (boot_.empty() || actor.kind() != "thread" || !causality::stable(actor) || actor.scope() != event.host_id())
		return false;
	const auto& text = actor.opaque_id();
	auto key = std::pair{text, actor.generation()};
	const auto action = event.lifecycle().action();
	const bool retiring = action == causality::v1::ResourceLifecycle::DESTROY;
	if (action == causality::v1::ResourceLifecycle::CREATE || event.transition().reason() == "sched_process_exec")
		threads_.erase(key);
	if (auto it = threads_.find(key); it != threads_.end() && it->second.process().scope() == event.host_id()) {
		*event.mutable_execution_scope() = it->second;
		if (retiring)
			threads_.erase(it);
		return true;
	}
	uint32_t pid = 0, tid = 0;
	const auto* end = text.data() + text.size();
	const auto [sep, ec] = std::from_chars(text.data(), end, pid);
	if (ec != std::errc{} || sep == end || *sep != ':' || !pid)
		return false;
	const auto [last, err] = std::from_chars(sep + 1, end, tid);
	if (err != std::errc{} || last != end || !tid)
		return false;
	const auto dir = root_ + "/" + std::to_string(pid);
	const auto task = dir + "/task/" + std::to_string(tid);
	if (birth_ns(task) != actor.generation())
		return false;
	causality::v1::ExecutionScope scope;
	const auto local = namespace_id(task);
	if (!local || !read_process_scope(dir, boot_, event.host_id(), pid, scope) ||
	    birth_ns(task) != actor.generation())
		return false;
	scope.set_host_tid(tid);
	scope.set_namespace_tid(local);
	*scope.mutable_owner() = actor;
	*event.mutable_execution_scope() = scope;
	if (retiring)
		return true;
	if (threads_.size() >= 4096)
		threads_.erase(threads_.begin());
	threads_.insert_or_assign(std::move(key), std::move(scope));
	return true;
}
}  // namespace etrace::agent
