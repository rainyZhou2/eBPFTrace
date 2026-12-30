#include "agent/source/sdk_socket.h"
#include "core/causality/evidence.h"

#include <fcntl.h>
#include <google/protobuf/json/json.h>
#include <poll.h>
#include <sys/file.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/un.h>
#include <unistd.h>
#include <algorithm>
#include <nlohmann/json.hpp>

#include <array>
#include <cerrno>
#include <charconv>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <sstream>
#include <vector>
#include "agent/source/latency_frame.h"
#include "agent/source/process_scope.h"

#include "platform/error.h"
#include "platform/hex.h"

namespace etrace::agent {
namespace {
bool sdk_provider(std::string_view provider) {
	return provider == "etrace-cupti" || provider == "etrace-nccl" || provider == "etrace-rdma" ||
	       provider == "etrace-pytorch" || provider == "etrace-pytorch-fr" || provider == "etrace-workload";
}

[[noreturn]] void fail(const char* what) {
	throw Error(std::string("fact socket ") + what + ": " + std::strerror(errno));
}
}  // namespace

struct SdkSocket::Peer {
	explicit Peer(int pid) : fd(static_cast<int>(::syscall(SYS_pidfd_open, pid, 0))) {}
	~Peer() {
		if (fd >= 0)
			::close(fd);
	}
	Peer(const Peer&) = delete;
	Peer& operator=(const Peer&) = delete;
	bool active() const {
		pollfd current{fd, POLLIN, 0};
		return fd >= 0 && ::poll(&current, 1, 0) == 0;
	}
	int fd;
	causality::v1::ExecutionScope base;
	std::map<uint32_t, uint32_t> tids;
};

SdkSocket::SdkSocket(std::string path, std::string host, causality::IEventSink& sink, telemetry::Registry& reg,
                     uint32_t coverage_pid, uint32_t storage_pid, uint32_t peer_pid, std::string job)
    : job_(std::move(job)),
      gap_source_("sdk-loss-" + random_hex(16)),
      path_(std::move(path)),
      host_(std::move(host)),
      sink_(sink),
      rejected_(reg.counter(coverage_pid ? "etrace_agent_coverage_rejected_total" : "etrace_agent_sdk_rejected_total")),
      received_(reg.counter(coverage_pid ? "etrace_agent_coverage_received_total" : "etrace_agent_sdk_received_total")),
      stream_gaps_(reg.counter("etrace_agent_sdk_stream_gaps_total")),
      stream_closed_(reg.counter("etrace_agent_sdk_stream_closed_total")),
      stream_empty_(reg.counter("etrace_agent_sdk_stream_empty_total")),
      coverage_pid_(coverage_pid),
      storage_pid_(storage_pid),
      peer_pid_(peer_pid),
      peer_uid_(::geteuid()),
      peer_gid_(::getegid()) {
	if (storage_pid_) {
		if (coverage_pid_ || storage_pid_ > INT32_MAX)
			throw Error("storage producer requires a separate SDK socket and valid PID");
		storage_peer_ = std::make_unique<Peer>(static_cast<int>(storage_pid_));
		if (!storage_peer_->active())
			throw Error("cannot pin active storage producer");
	}
	std::ifstream("/proc/sys/kernel/random/boot_id") >> boot_;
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
		if (peer_pid_) {
			if (coverage_pid_ || storage_pid_ || peer_pid_ > INT32_MAX)
				throw Error("invalid SDK peer");
			pid_fd_ = static_cast<int>(::syscall(SYS_pidfd_open, peer_pid_, 0));
			if (pid_fd_ < 0)
				fail("pin SDK peer");
			std::ifstream status("/proc/" + std::to_string(peer_pid_) + "/status");
			bool uid = false, gid = false;
			std::string line;
			while (std::getline(status, line)) {
				if (line.starts_with("Uid:"))
					uid = static_cast<bool>(std::istringstream(line.substr(4)) >> peer_uid_);
				if (line.starts_with("Gid:"))
					gid = static_cast<bool>(std::istringstream(line.substr(4)) >> peer_gid_);
			}
			pollfd peer{pid_fd_, POLLIN, 0};
			if (!uid || !gid || ::poll(&peer, 1, 0) != 0)
				throw Error("invalid SDK peer credentials");
		}
		if (coverage_pid_) {
			pid_fd_ = static_cast<int>(::syscall(SYS_pidfd_open, coverage_pid_, 0));
			if (pid_fd_ < 0)
				fail("pin trusted producer");
		}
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
		const int rcvbuf = 16 * 1024 * 1024;
		(void)::setsockopt(fd_, SOL_SOCKET, SO_RCVBUF, &rcvbuf, sizeof(rcvbuf));
		// SO_PASSCRED can autobind a socket on connect, so probe stale paths first.
		const int pass = 1;
		if (::setsockopt(fd_, SOL_SOCKET, SO_PASSCRED, &pass, sizeof(pass)))
			fail("credentials");
		if (::bind(fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)))
			fail("bind");
		bound = true;
		if (peer_pid_ && peer_gid_ != ::getegid() && ::chown(path_.c_str(), -1, peer_gid_))
			fail("set SDK peer group");
		if (::chmod(path_.c_str(), peer_pid_ ? 0620 : 0600))
			fail("restrict");
		advertise({});
	} catch (...) {
		if (pid_fd_ >= 0)
			::close(pid_fd_);
		if (fd_ >= 0)
			::close(fd_);
		if (bound)
			::unlink(path_.c_str());
		::close(lock_);
		throw;
	}
}

void SdkSocket::advertise(const causality::v1::ContractCapabilities& remote) {
	using Event = causality::v1::Event;
	std::vector<int> tags;
	for (auto tag : {Event::kCoverageManifest, Event::kGroupMembership, Event::kStorageIo, Event::kWorkloadPhase,
	                 Event::kBatchMembership, Event::kTopologyBinding}) {
		if ((tag == Event::kStorageIo || tag == Event::kTopologyBinding) &&
		    (!storage_peer_ || !storage_peer_->active()))
			continue;
		if ((tag == Event::kCoverageManifest) == (coverage_pid_ != 0) && remote.contract_revision() &&
		    std::ranges::find(remote.payload_tags(), static_cast<uint32_t>(tag)) != remote.payload_tags().end())
			tags.push_back(tag);
	}
	struct stat ns{};
	const auto ns_path = peer_pid_ ? "/proc/" + std::to_string(peer_pid_) + "/ns/pid" : "/proc/self/ns/pid";
	const bool frames = !coverage_pid_ && !job_.empty() && ::stat(ns_path.c_str(), &ns) == 0;
	auto data = nlohmann::json{
	        {"contract_revision", tags.empty() ? 0 : 1},
	        {"stream_receipts", coverage_pid_ || job_.empty() ? 0 : 1},
	        {"latency_frame", frames ? 1 : 0},
	        {"latency_pidns", frames ? ns.st_ino : 0},
	        {"payload_tags",
	         tags}}.dump();
	if (data == advertised_)
		return;
	auto dest = path_ + ".capabilities";
	auto tmp = dest + ".XXXXXX";
	int fd = ::mkostemp(tmp.data(), O_CLOEXEC);
	if (fd < 0)
		fail("create capabilities");
	struct Temporary {
		int fd;
		const char* path;
		~Temporary() {
			::close(fd);
			::unlink(path);
		}
	} file{fd, tmp.c_str()};
	if (::write(fd, data.data(), data.size()) != static_cast<ssize_t>(data.size()) ||
	    (peer_pid_ && peer_gid_ != ::getegid() && ::fchown(fd, -1, peer_gid_)) ||
	    ::fchmod(fd, peer_pid_ ? 0440 : 0400) || ::rename(tmp.c_str(), dest.c_str()))
		fail("publish capabilities");
	advertised_ = std::move(data);
}

SdkSocket::~SdkSocket() {
	::unlink((path_ + ".capabilities").c_str());
	if (pid_fd_ >= 0)
		::close(pid_fd_);
	::close(fd_);
	::unlink(path_.c_str());
	::close(lock_);
}

bool SdkSocket::assign_scope(causality::v1::Event& e, int pid) {
	if (boot_.empty() || pid <= 0)
		return false;
	const auto proc = "/proc/" + std::to_string(pid);
	auto found = peers_.find(pid);
	if (found == peers_.end() || !found->second->active()) {
		if (found != peers_.end())
			peers_.erase(found);
		auto fresh = std::make_unique<Peer>(pid);
		if (!read_process_scope(proc, boot_, host_, pid, fresh->base) || !fresh->active())
			return false;
		if (peers_.size() >= 256)
			peers_.erase(peers_.begin());
		found = peers_.emplace(pid, std::move(fresh)).first;
	}
	auto& peer = *found->second;
	auto& scope = *e.mutable_execution_scope();
	scope = peer.base;
	if (e.actor().kind() == "thread") {
		auto& actor = *e.mutable_actor();
		const auto prefix = std::to_string(scope.namespace_tgid()) + ":";
		std::string_view text = actor.opaque_id();
		if (!text.starts_with(prefix))
			return false;
		text.remove_prefix(prefix.size());
		uint32_t local = 0;
		auto [p, ec] = std::from_chars(text.data(), text.data() + text.size(), local);
		if (ec != std::errc{} || p != text.data() + text.size() || !local)
			return false;
		const auto tasks = proc + "/task/";
		uint32_t host = local;
		if (scope.host_tgid() != scope.namespace_tgid()) {
			if (!peer.tids.contains(local)) {
				peer.tids.clear();
				std::error_code error;
				std::filesystem::directory_iterator it(tasks, error);
				for (size_t i = 0; i < 4096 && !error && it != std::filesystem::directory_iterator{};
				     ++i, it.increment(error)) {
					const auto name = it->path().filename().string();
					uint32_t tid = 0;
					if (std::from_chars(name.data(), name.data() + name.size(), tid).ec ==
					    std::errc{})
						peer.tids.emplace(namespace_id(it->path().string()), tid);
				}
			}
			auto match = peer.tids.find(local);
			host = match == peer.tids.end() ? 0 : match->second;
		}
		const auto dir = tasks + std::to_string(host);
		if (!host || !causality::stable(actor) || namespace_id(dir) != local ||
		    birth_ns(dir) != actor.generation()) {
			peer.tids.erase(local);
			actor.set_partial(true);
		} else {
			actor.set_opaque_id(std::to_string(pid) + ":" + std::to_string(host));
			scope.set_namespace_tid(local);
			scope.set_host_tid(host);
			*scope.mutable_owner() = actor;
		}
	}
	for (auto& r : e.resources()) {
		if (!causality::stable(r) || r.scope() != host_)
			continue;
		if (r.kind() == "gpu_partition")
			*scope.mutable_device() = r;
		if (r.kind() == "gpu")
			*scope.mutable_physical_device() = r;
		if (r.kind() == "cuda_context")
			*scope.mutable_context() = r;
		if (r.kind() == "cuda_stream")
			*scope.mutable_stream() = r;
	}
	if (!scope.has_device() && scope.has_physical_device())
		*scope.mutable_device() = scope.physical_device();
	if (causality::stable(e.collective().device()))
		*scope.mutable_device() = e.collective().device();
	if (e.actor().kind() == "cuda_stream" && causality::stable(e.actor()))
		*scope.mutable_stream() = e.actor();
	return peer.active();
}

void SdkSocket::gap(const StreamLoss& loss) {
	stream_gaps_.Increment();
	causality::v1::Event e;
	e.set_schema_version(1);
	e.set_provider("etrace-agent");
	e.mutable_id()->set_source_instance(gap_source_);
	auto* stamp = e.mutable_stamp();
	stamp->set_domain("unix");
	stamp->set_raw_ns(unix_nano(now()));
	stamp->set_normalized_ns(stamp->raw_ns());
	stamp->set_calibration_epoch(1);
	auto* g = e.mutable_gap();
	g->set_affected_source(loss.source);
	g->set_reason(loss.reason);
	g->set_first_missing(loss.first);
	g->set_last_missing(loss.last);
	if (!sink_.emit(std::move(e)).ok())
		rejected_.Increment();
}

bool SdkSocket::pulse(std::string_view bytes, int pid) {
	if (job_.empty() || coverage_pid_ || bytes.size() > 2048)
		return false;
	StreamPulse p;
	try {
		const auto data = nlohmann::json::parse(bytes);
		if (data.at("job") != job_ || (data.at("host") != "" && data.at("host") != host_) ||
		    !data.at("closed").is_boolean())
			return false;
		p.source = data.at("source").get<std::string>();
		p.provider = data.at("provider").get<std::string>();
		if (!sdk_provider(p.provider))
			return false;
		for (const auto* key : {"pulse", "first", "last", "sent", "dropped", "watermark"})
			if (!data.at(key).is_number_unsigned())
				return false;
		p.pulse = data.at("pulse");
		p.last = data.at("last");
		p.sent = data.at("sent");
		p.dropped = data.at("dropped");
		p.closed = data.at("closed");
		if (data.at("first") != (p.last ? 1 : 0) || data.at("watermark") != p.last)
			return false;
	} catch (const nlohmann::json::exception&) {
		return false;
	}
	const auto outcome = streams_.pulse(p, pid, SdkStreams::Clock::now());
	if (outcome.loss)
		gap(*outcome.loss);
	if (outcome.closed)
		stream_closed_.Increment();
	if (outcome.empty)
		stream_empty_.Increment();
	return outcome.accepted;
}

bool SdkSocket::process(std::string_view bytes, int pid) {
	constexpr std::string_view prefix = "ETRACE/1 ";
	if (bytes.starts_with(prefix))
		return pulse(bytes.substr(prefix.size()), pid);
	if (bytes.starts_with(latency_magic)) {
		if (coverage_pid_)
			return false;
		auto events = decode_latency_frame(bytes, job_, host_);
		if (events.empty())
			return false;
		auto& first = events.front();
		if (!streams_.accepts(first.id().source_instance(), first.provider(), pid, first.id().sequence(), true))
			return false;
		const bool scoped = assign_scope(first, pid);
		if (!scoped)
			first.clear_execution_scope();
		for (size_t i = 1; scoped && i < events.size(); ++i)
			*events[i].mutable_execution_scope() = first.execution_scope();
		bool complete = true;
		for (auto& event : events)
			complete &= deliver(std::move(event), pid);
		return complete;
	}
	namespace v1 = causality::v1;
	v1::Event e;
	if (!google::protobuf::json::JsonStringToMessage(bytes, &e).ok() || !causality::valid(e.id()) ||
	    e.has_capabilities() || e.has_execution_scope() || !e.dependencies().empty() || !e.probe_source().empty() ||
	    !e.workload_class().empty() || !e.workload_cohort().empty() || !e.probe_version().empty() ||
	    e.capture_ref().size() > 256 ||
	    std::ranges::any_of(e.capture_ref(), [](unsigned char c) { return c < 32 || c == 127; }) ||
	    (e.has_device_stall() || e.has_coverage_manifest()) != (coverage_pid_ != 0))
		return false;
	if (coverage_pid_) {
		if (!e.capture_ref().empty() && !e.has_device_stall())
			return false;
		if (e.host_id().empty())
			e.set_host_id(host_);
		return e.host_id() == host_ && causality::valid_device_evidence(e) && sink_.emit(std::move(e)).ok();
	}
	if (e.provider() == "etrace-storage" || e.has_storage_io() || e.has_topology_binding() ||
	    !e.capture_ref().empty()) {
		if (!storage_peer_ || static_cast<uint32_t>(pid) != storage_pid_ || !storage_peer_->active() ||
		    e.host_id() != host_ || e.job_id().empty())
			return false;
		if (e.has_storage_io()) {
			if (!causality::valid_storage_io(e) || !assign_scope(e, pid))
				return false;
		} else if (e.has_topology_binding()) {
			if (!causality::valid_topology(e))
				return false;
		} else if (e.provider() != "etrace-workload" || e.workload_phase().phase() != "CHECKPOINT_WAIT" ||
		           e.workload_phase().engine_version() != "storage-v1" ||
		           !causality::valid(e.workload_phase().boundary_ref())) {
			return false;
		}
		return storage_peer_->active() && sink_.emit(std::move(e)).ok();
	}
	if (!sdk_provider(e.provider()) || (e.has_gap() && !e.gap().affected_source().empty() &&
	                                    e.gap().affected_source() != e.id().source_instance()))
		return false;
	if (!e.has_gap() && causality::latency_kind(e).empty() &&
	    !((e.provider() == "etrace-cupti" &&
	       (e.has_activity() || e.has_wait() || e.has_synchronization() || e.has_lifecycle())) ||
	      (e.provider() == "etrace-rdma" && e.has_rdma()) || causality::valid_progress_service(e, host_) ||
	      (e.provider() == "etrace-workload" && (e.has_workload_phase() || e.has_batch_membership())) ||
	      ((e.provider() == "etrace-pytorch" || e.provider() == "etrace-pytorch-fr" ||
	        e.provider() == "etrace-nccl") &&
	       (e.has_collective() || e.has_group_membership()))))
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
	if ((e.has_activity() || e.has_collective() || e.has_rdma() || e.has_execution() || e.has_synchronization() ||
	     e.has_wait() || e.has_observation() || e.has_workload_phase() || e.has_batch_membership() ||
	     e.has_lifecycle()) &&
	    !assign_scope(e, pid)) {
		e.clear_execution_scope();
		if (e.actor().kind() == "thread")
			e.mutable_actor()->set_partial(true);
		if (e.activity().has_coverage_heartbeat() || !e.collective().bridge_id().empty() ||
		    e.has_workload_phase() || e.has_batch_membership() || e.actor().kind() == "cuda_stream" ||
		    std::ranges::any_of(e.resources(), [](const auto& r) {
			    return r.kind() == "gpu" || r.kind() == "gpu_partition" || r.kind() == "cuda_context" ||
			           r.kind() == "cuda_stream";
		    }))
			return false;
	}
	return deliver(std::move(e), pid);
}

bool SdkSocket::deliver(causality::v1::Event e, int pid) {
	const auto sequence = e.id().sequence();
	const auto source = e.id().source_instance();
	if (!streams_.accepts(source, e.provider(), pid, sequence) || !sink_.emit(std::move(e)).ok())
		return false;
	if (auto loss = streams_.received(source, sequence))
		gap(*loss);
	return true;
}

void SdkSocket::run(std::stop_token stop, uint32_t batch) {
	if (!batch || batch > max_receive_batch)
		throw Error("invalid SDK receive batch");
	struct Datagram {
		std::array<char, 65536> data;
		alignas(cmsghdr) char control[CMSG_SPACE(sizeof(ucred))];
		iovec io;
	};
	std::vector<Datagram> buffers(batch);
	std::vector<mmsghdr> messages(batch);
	for (uint32_t i = 0; i < batch; ++i) {
		auto& slot = buffers[i];
		slot.io = {slot.data.data(), slot.data.size()};
		auto& header = messages[i].msg_hdr;
		header.msg_iov = &slot.io;
		header.msg_iovlen = 1;
		header.msg_control = slot.control;
	}
	pollfd poll_fd{fd_, POLLIN, 0};
	auto next = SdkStreams::Clock::now() + 1s;
	while (!stop.stop_requested()) {
		const auto current = SdkStreams::Clock::now();
		if (current >= next) {
			for (const auto& loss : streams_.expire(current))
				gap(loss);
			next = current + 1s;
		}
		auto status = ::poll(&poll_fd, 1, 100);
		if (status < 0 && errno == EINTR)
			continue;
		if (status < 0 || (poll_fd.revents & (POLLERR | POLLNVAL | POLLHUP)))
			fail("poll");
		if (!status)
			continue;
		const auto deadline = SdkStreams::Clock::now() + 2ms;
		for (uint32_t remaining = 256;
		     remaining && !stop.stop_requested() && SdkStreams::Clock::now() < deadline;) {
			const auto limit = std::min(batch, remaining);
			for (uint32_t i = 0; i < limit; ++i)
				messages[i].msg_hdr.msg_controllen = sizeof(buffers[i].control);
			int received;
			if (batch == 1) {
				const auto n = ::recvmsg(fd_, &messages.front().msg_hdr, MSG_DONTWAIT);
				received = n < 0 ? -1 : 1;
				if (n >= 0)
					messages.front().msg_len = static_cast<unsigned>(n);
			} else {
				received = ::recvmmsg(fd_, messages.data(), limit, MSG_DONTWAIT, nullptr);
			}
			if (received < 0 && (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK))
				break;
			if (received < 0)
				fail("receive");
			if (!received)
				break;
			remaining -= received;
			for (int i = 0; i < received; ++i) {
				auto& msg = messages[i].msg_hdr;
				auto* header = CMSG_FIRSTHDR(&msg);
				ucred sender{};
				if (!header || header->cmsg_level != SOL_SOCKET ||
				    header->cmsg_type != SCM_CREDENTIALS ||
				    header->cmsg_len != CMSG_LEN(sizeof(sender)) ||
				    (msg.msg_flags & (MSG_TRUNC | MSG_CTRUNC))) {
					rejected_.Increment();
					continue;
				}
				std::memcpy(&sender, CMSG_DATA(header), sizeof(sender));
				pollfd peer{pid_fd_, POLLIN, 0};
				if (sender.uid != peer_uid_ ||
				    (peer_pid_ &&
				     (static_cast<uint32_t>(sender.pid) != peer_pid_ || ::poll(&peer, 1, 0) != 0)) ||
				    (coverage_pid_ && (static_cast<uint32_t>(sender.pid) != coverage_pid_ ||
				                       ::poll(&peer, 1, 0) != 0)) ||
				    !process({buffers[i].data.data(), messages[i].msg_len}, sender.pid))
					rejected_.Increment();
				else
					received_.Increment();
			}
		}
	}
	for (const auto& loss : streams_.expire(SdkStreams::Clock::now(), true))
		gap(loss);
}

}  // namespace etrace::agent
