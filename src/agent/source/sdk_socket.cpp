#include "agent/source/sdk_socket.h"

#include <fcntl.h>
#include <google/protobuf/json/json.h>
#include <poll.h>
#include <sys/file.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <unistd.h>

#include <array>
#include <cerrno>
#include <cstring>
#include <filesystem>
#include <set>

#include "platform/error.h"

namespace etrace::agent {
namespace {
[[noreturn]] void fail(const char* what) {
	throw Error(std::string("fact socket ") + what + ": " + std::strerror(errno));
}
}  // namespace

SdkSocket::SdkSocket(std::string path, std::string host, causality::IEventSink& sink, telemetry::Registry& reg)
    : path_(std::move(path)),
      host_(std::move(host)),
      sink_(sink),
      rejected_(reg.counter("etrace_agent_sdk_rejected_total")) {
	sockaddr_un addr{};
	addr.sun_family = AF_UNIX;
	if (path_.empty() || path_[0] != '/' || path_.size() >= sizeof(addr.sun_path) ||
	    path_.find('\0') != std::string::npos)
		throw Error("invalid fact socket path");
	std::memcpy(addr.sun_path, path_.c_str(), path_.size() + 1);
	struct stat info{};
	const auto parent = std::filesystem::path(path_).parent_path();
	if (::lstat(parent.c_str(), &info) != 0 || !S_ISDIR(info.st_mode) || (info.st_mode & 0022) ||
	    info.st_uid != ::geteuid())
		throw Error("fact socket requires a private agent-owned directory");
	lock_ = ::open((path_ + ".lock").c_str(), O_CLOEXEC | O_CREAT | O_NOFOLLOW | O_RDWR, 0600);
	if (lock_ < 0)
		fail("open lock");
	bool bound = false;
	try {
		if (::flock(lock_, LOCK_EX | LOCK_NB) != 0)
			fail("lock");
		fd_ = ::socket(AF_UNIX, SOCK_DGRAM | SOCK_CLOEXEC | SOCK_NONBLOCK, 0);
		if (fd_ < 0)
			fail("create");
		if (::lstat(path_.c_str(), &info) == 0) {
			if (!S_ISSOCK(info.st_mode) || info.st_uid != ::geteuid())
				throw Error("unsafe existing socket path");
			if (::connect(fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == 0 ||
			    errno != ECONNREFUSED)
				throw Error("socket path in use");
			if (::unlink(path_.c_str()))
				fail("remove stale socket");
		} else if (errno != ENOENT)
			fail("inspect");
		// SO_PASSCRED can autobind a socket on connect, so probe stale paths first.
		const int pass = 1;
		if (::setsockopt(fd_, SOL_SOCKET, SO_PASSCRED, &pass, sizeof(pass)))
			fail("credentials");
		if (::bind(fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)))
			fail("bind");
		bound = true;
		if (::chmod(path_.c_str(), 0600))
			fail("restrict");
	} catch (...) {
		if (fd_ >= 0)
			::close(fd_);
		if (bound)
			::unlink(path_.c_str());
		::close(lock_);
		throw;
	}
}

SdkSocket::~SdkSocket() {
	::close(fd_);
	::unlink(path_.c_str());
	::close(lock_);
}

bool SdkSocket::process(std::string_view bytes) {
	namespace v1 = causality::v1;
	v1::Event e;
	if (!google::protobuf::json::JsonStringToMessage(bytes, &e).ok() || !causality::valid(e.id()) ||
	    e.has_capabilities() || !e.dependencies().empty() || e.has_device_stall())
		return false;
	static const std::set<std::string> providers = {"etrace-cupti", "etrace-nccl", "etrace-pytorch",
	                                                "etrace-pytorch-fr", "etrace-rdma"};
	if (!providers.contains(e.provider()))
		return false;
	if (!e.has_gap() &&
	    !((e.provider() == "etrace-cupti" && (e.has_activity() || e.has_wait() || e.has_synchronization())) ||
	      (e.provider() == "etrace-rdma" && e.has_rdma()) ||
	      ((e.provider() == "etrace-pytorch" || e.provider() == "etrace-pytorch-fr" ||
	        e.provider() == "etrace-nccl") &&
	       e.has_collective())))
		return false;
	auto fill = [&](v1::Identity* id) {
		if (id->scope().empty())
			id->set_scope(host_);
	};
	if (e.has_actor())
		fill(e.mutable_actor());
	for (auto& r : *e.mutable_resources())
		fill(&r);
	if (e.has_collective() && e.collective().has_device())
		fill(e.mutable_collective()->mutable_device());
	if (e.has_wait())
		for (auto& r : *e.mutable_wait()->mutable_prerequisites())
			fill(&r);
	if (e.has_lifecycle())
		fill(e.mutable_lifecycle()->mutable_resource());
	return sink_.emit(std::move(e)).ok();
}

void SdkSocket::run(std::stop_token stop) {
	std::array<char, 65536> data;
	pollfd poll_fd{fd_, POLLIN, 0};
	while (!stop.stop_requested()) {
		auto status = ::poll(&poll_fd, 1, 100);
		if (status < 0 && errno == EINTR)
			continue;
		if (status < 0 || (poll_fd.revents & (POLLERR | POLLNVAL | POLLHUP)))
			fail("poll");
		if (!status)
			continue;
		iovec io{data.data(), data.size()};
		alignas(cmsghdr) char control[CMSG_SPACE(sizeof(ucred))]{};
		msghdr msg{};
		msg.msg_iov = &io;
		msg.msg_iovlen = 1;
		msg.msg_control = control;
		msg.msg_controllen = sizeof(control);
		ssize_t count = ::recvmsg(fd_, &msg, 0);
		if (count < 0 && (errno == EAGAIN || errno == EINTR))
			continue;
		if (count < 0)
			fail("receive");
		auto* header = CMSG_FIRSTHDR(&msg);
		ucred sender{};
		if (!header || header->cmsg_level != SOL_SOCKET || header->cmsg_type != SCM_CREDENTIALS ||
		    header->cmsg_len != CMSG_LEN(sizeof(sender)) || (msg.msg_flags & (MSG_TRUNC | MSG_CTRUNC))) {
			rejected_.Increment();
			continue;
		}
		std::memcpy(&sender, CMSG_DATA(header), sizeof(sender));
		if (sender.uid != ::geteuid() || !process({data.data(), static_cast<size_t>(count)}))
			rejected_.Increment();
	}
}

}  // namespace etrace::agent
