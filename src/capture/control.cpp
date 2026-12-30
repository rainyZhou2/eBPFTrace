#include "capture/control.h"

#include <arpa/inet.h>
#include <fcntl.h>
#include <poll.h>
#include <sys/file.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cstring>
#include <set>

#include "agent/freeze_file.h"
#include "capture/publication.h"
#include "platform/digest.h"
#include "platform/hex.h"
#include "platform/sync.h"

namespace etrace::capture {
namespace {
namespace fs = std::filesystem;
namespace io = recorder::io;
using json = nlohmann::json;
using io::File;
using namespace std::chrono;
constexpr size_t max_request = 64 << 10;

sockaddr_un address(const std::string& path) {
	sockaddr_un addr{};
	if (path.empty() || path[0] != '/' || path.find('\0') != std::string::npos ||
	    path.size() >= sizeof addr.sun_path)
		throw Error("invalid local control socket");
	addr.sun_family = AF_UNIX;
	std::memcpy(addr.sun_path, path.c_str(), path.size() + 1);
	return addr;
}

ucred peer(int fd) {
	ucred cred{};
	socklen_t size = sizeof cred;
	if (::getsockopt(fd, SOL_SOCKET, SO_PEERCRED, &cred, &size) < 0 || size != sizeof cred || cred.pid <= 0)
		throw Error("cannot verify local peer");
	return cred;
}

bool ready(std::stop_token token, int fd, milliseconds timeout) {
	const auto end = steady_clock::now() + timeout;
	pollfd p{fd, POLLIN, 0};
	while (!token.stop_requested() && steady_clock::now() < end) {
		const int rc = ::poll(&p, 1, 100);
		if (rc < 0 && errno != EINTR)
			io::fail("control poll");
		if (rc > 0)
			return (p.revents & POLLIN) != 0;
	}
	return false;
}

void send_packet(int fd, const json& body, int result = -1) {
	auto bytes = body.dump(-1, ' ', false, json::error_handler_t::replace);
	if (bytes.size() > max_request)
		throw Error("oversize control packet");
	uint32_t length = htonl(bytes.size());
	iovec iov[] = {{&length, sizeof length}, {bytes.data(), bytes.size()}};
	msghdr msg{};
	msg.msg_iov = iov;
	msg.msg_iovlen = 2;
	alignas(cmsghdr) unsigned char buffer[CMSG_SPACE(sizeof(int))]{};
	if (result >= 0) {
		msg.msg_control = buffer;
		msg.msg_controllen = sizeof buffer;
		auto* c = CMSG_FIRSTHDR(&msg);
		c->cmsg_level = SOL_SOCKET;
		c->cmsg_type = SCM_RIGHTS;
		c->cmsg_len = CMSG_LEN(sizeof result);
		std::memcpy(CMSG_DATA(c), &result, sizeof result);
	}
	if (::sendmsg(fd, &msg, MSG_NOSIGNAL | MSG_DONTWAIT) != static_cast<ssize_t>(sizeof length + bytes.size()))
		io::fail("send control packet");
}

Response receive(int fd, bool allow_result) {
	std::array<char, max_request + 4> buffer{};
	iovec iov{buffer.data(), buffer.size()};
	msghdr msg{};
	msg.msg_iov = &iov;
	msg.msg_iovlen = 1;
	alignas(cmsghdr) unsigned char control[CMSG_SPACE(sizeof(int))]{};
	if (allow_result) {
		msg.msg_control = control;
		msg.msg_controllen = sizeof control;
	}
	auto bytes = ::recvmsg(fd, &msg, MSG_DONTWAIT | MSG_CMSG_CLOEXEC);
	if (bytes < 0)
		io::fail("receive control packet");
	Response response;
	int count = 0;
	for (auto* c = CMSG_FIRSTHDR(&msg); c; c = CMSG_NXTHDR(&msg, c)) {
		if (c->cmsg_level != SOL_SOCKET || c->cmsg_type != SCM_RIGHTS || c->cmsg_len < CMSG_LEN(sizeof(int)))
			continue;
		for (size_t offset = 0; offset + sizeof(int) <= c->cmsg_len - CMSG_LEN(0); offset += sizeof(int)) {
			int f = -1;
			std::memcpy(&f, CMSG_DATA(c) + offset, sizeof f);
			response.file = File(f);
			++count;
		}
	}
	uint32_t length;
	std::memcpy(&length, buffer.data(), sizeof length);
	if (count > 1 || (msg.msg_flags & (MSG_TRUNC | MSG_CTRUNC)) || bytes <= 4 || ntohl(length) != bytes - 4)
		throw Error("invalid control frame");
	std::set<std::string> keys;
	response.body = json::parse(
	        buffer.data() + 4, buffer.data() + bytes, [&](int d, json::parse_event_t event, auto& value) {
		        if (d > 6 || (!allow_result && ((event == json::parse_event_t::object_start && d != 0) ||
		                                        event == json::parse_event_t::array_start ||
		                                        (event == json::parse_event_t::key &&
		                                         !keys.insert(value.template get<std::string>()).second))))
			        throw Error("invalid nested or duplicate control field");
		        return true;
	        });
	if (!response.body.is_object())
		throw Error("invalid local request");
	return response;
}

void ensure_directory(const fs::path& path, std::optional<uint32_t> group) {
	const auto mode = group ? 0710 : 0700;
	if (::mkdir(path.c_str(), mode) == 0) {
		if (group && (::chown(path.c_str(), -1, *group) || ::chmod(path.c_str(), mode)))
			io::fail("set local control group");
	}
	auto dir = io::parent(path / "control");
	struct stat st{};
	if (::fstat(dir.get(), &st) < 0 || st.st_uid != geteuid() || (st.st_mode & (group ? 0027 : 0077)) ||
	    (group && (st.st_gid != *group || !(st.st_mode & 0010))))
		throw Error("local control requires an agent-owned private directory");
}

bool valid_id(std::string_view id) {
	return !id.empty() && id.size() <= 128 &&
	       id.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-") == id.npos;
}

json capture_cost(const LocalConfig& config) {
	const auto cost = config.host_demand();
	return {{"cpu_millis", cost.cpu_millis},
	        {"bpf_cpu_millis", cost.bpf_cpu_millis},
	        {"rss_bytes", cost.rss_bytes},
	        {"map_bytes", cost.map_bytes},
	        {"write_bytes_per_second", cost.write_bytes_per_second}};
}

Response failure(int code, const char* message) {
	return {json{{"code", code}, {"error", message}}};
}
}  // namespace

Response request(std::stop_token stop, const std::string& path, const json& body) {
	auto addr = address(path);
	struct stat st{};
	if (::lstat(path.c_str(), &st) < 0 || !S_ISSOCK(st.st_mode) || (st.st_mode & 0007))
		throw Error("missing or unsafe local control socket");
	File socket(::socket(AF_UNIX, SOCK_SEQPACKET | SOCK_CLOEXEC | SOCK_NONBLOCK, 0));
	if (::connect(socket.get(), reinterpret_cast<const sockaddr*>(&addr), sizeof addr))
		io::fail("connect control socket");
	if (peer(socket.get()).uid != st.st_uid)
		throw Error("control socket peer identity changed");
	send_packet(socket.get(), body);
	if (!ready(stop, socket.get(), 6s))
		throw recorder::ArchiveLimit("control request deadline exceeded");
	return receive(socket.get(), true);
}

ControlServer::ControlServer(const LocalConfig& config, const pb::CaptureMetadata& meta, recorder::History& history,
                             LocalPlanStore& plans, const BatchTap& tap, log::Logger logger)
    : config_(config), metadata_(meta), history_(history), plans_(plans), tap_(tap), log_(std::move(logger)) {
	auto& c = config_.control;
	auto& path = c.socket;
	auto addr = address(path);
	ensure_directory(fs::path(path).parent_path(), c.group);
	lock_ = io::open(path + ".lock", O_CREAT | O_RDWR);
	if (::flock(lock_.get(), LOCK_EX | LOCK_NB))
		throw Error("control socket already in use");
	struct stat existing{};
	if (!::lstat(path.c_str(), &existing)) {
		File old(::socket(AF_UNIX, SOCK_SEQPACKET | SOCK_NONBLOCK | SOCK_CLOEXEC, 0));
		if (!S_ISSOCK(existing.st_mode) || existing.st_uid != geteuid() ||
		    !::connect(old.get(), reinterpret_cast<sockaddr*>(&addr), sizeof addr) || errno != ECONNREFUSED ||
		    ::unlink(path.c_str()))
			throw Error("refusing to overwrite existing control path");
	}
	socket_ = File(::socket(AF_UNIX, SOCK_SEQPACKET | SOCK_NONBLOCK | SOCK_CLOEXEC, 0));
	if (::bind(socket_.get(), reinterpret_cast<const sockaddr*>(&addr), sizeof addr))
		io::fail("bind control socket");
	if ((c.group && ::chown(path.c_str(), -1, *c.group)) || ::chmod(path.c_str(), c.group ? 0660 : 0600) ||
	    ::listen(socket_.get(), 16)) {
		::unlink(path.c_str());
		throw Error("cannot secure local control socket");
	}
}

ControlServer::~ControlServer() {
	if (::unlink(config_.control.socket.c_str()) && errno != ENOENT)
		std::fputs("etrace: failed to remove local control socket\n", stderr);
}

void ControlServer::update(const RuntimeSample& sample) {
	std::lock_guard lock(usage_mutex_);
	usage_ = sample;
}

Response ControlServer::handle(const json& body, agent::FactRuntime& facts) {
	if (body.at("version") != 1 || !valid_id(body.at("request_id").get<std::string>()))
		return failure(2, "invalid protocol version or request id");
	const auto op = body.at("op").get<std::string>();
	const auto cost = capture_cost(config_);
	for (const auto& [key, _] : body.items()) {
		if (key == "version" || key == "op" || key == "request_id" || key == "job" || key == "capture_id" ||
		    key == "generation" ||
		    ((op == "status" || op == "get-status" || op == "cancel" || op == "read-result") &&
		     (key == "incident_id" || key == "revision")) ||
		    (op == "read-index" &&
		     (key == "incident_id" || key == "revision" || key == "cursor" || key == "limit")) ||
		    (op == "cancel" && key == "confirm") ||
		    (op == "snapshot" && (key == "before_ms" || key == "after_ms")) ||
		    (op == "start-capture" &&
		     (key == "profile" || key == "ttl_ms" || key == "events_per_second" || cost.contains(key))))
			continue;
		return failure(2, "unsupported local control field");
	}
	const auto& o = config_.facts;
	const auto& r = config_.recorder;
	if (op == "capabilities") {
		auto names = json::array({"offcpu"});
		if (o.linux_events)
			names.push_back("etrace-linux");
		if (!o.sdk_socket.empty())
			names.push_back("sdk");
		return {json{{"code", 0},
		             {"version", 1},
		             {"minor_version", 1},
		             {"job", o.job_id},
		             {"capture_id", metadata_.session_id()},
		             {"generation", metadata_.process_generation()},
		             {"sources", names},
		             {"config_digest", config_.digest},
		             {"baseline_budget", cost},
		             {"supported_features",
		              {"status", "top", "snapshot", "start-capture", "get-status", "cancel", "read-result",
		               "read-index", "confirm-cancel"}},
		             {"effective_limits",
		              {{"before_ms", r.history.count()},
		               {"after_ms", 300000},
		               {"pins", r.max_pins},
		               {"events_per_second", o.events_per_second},
		               {"profile", "baseline"}}},
		             {"reason_codes", json::array()}}};
	}
	if (body.at("job") != o.job_id || body.at("capture_id") != metadata_.session_id() ||
	    body.at("generation") != metadata_.process_generation())
		return failure(3, "local capture scope changed");
	const auto id = body.value("incident_id", "");
	const auto revision = body.contains("revision") ? body.at("revision") : json(1u);
	if ((!id.empty() && !valid_id(id)) || !revision.is_number_unsigned() || revision < 1 || revision > 32 ||
	    (revision != 1 && (id.empty() || (op != "get-status" && op != "read-result" && op != "read-index"))))
		return failure(2, "invalid incident or revision");
	if ((op == "status" || op == "get-status") && !id.empty() && revision == 1) {
		const auto status = history_.incident_status(id);
		if (status.state == "unknown")
			return failure(2, "unknown incident id");
		json reply{{"code", 0}, {"state", status.state}, {"incident_id", id}, {"revision", 1}};
		if (status.revision)
			reply["latest_revision"] = status.revision;
		if (!status.followup.empty())
			reply["followup"] = status.followup;
		return {std::move(reply)};
	}
	if (id.empty() && (op == "status" || op == "get-status" || op == "top")) {
		const auto stats = history_.stats();
		const auto summary = tap_.summary();
		const auto telemetry = facts.telemetry();
		RuntimeSample usage;
		{
			std::lock_guard lock(usage_mutex_);
			usage = usage_;
		}
		const auto& host = usage.host_budget;
		const auto& resources = host.committed;
		const json budget = {{"enabled", config_.host_budget.enabled()},
		                     {"bottleneck", host.bottleneck},
		                     {"utilization", host.utilization},
		                     {"mean_10s", host.mean_10s},
		                     {"mean_60s", host.mean_60s},
		                     {"samples", host.samples},
		                     {"holders", host.holders},
		                     {"limited", host.limited},
		                     {"events_per_second", resources.events_per_second},
		                     {"export_bytes_per_second", resources.export_bytes_per_second},
		                     {"rss_bytes", resources.rss_bytes},
		                     {"map_bytes", resources.map_bytes},
		                     {"cpu_millis", resources.cpu_millis},
		                     {"bpf_cpu_millis", resources.bpf_cpu_millis},
		                     {"write_bytes_per_second", resources.write_bytes_per_second}};
		auto top = json::array();
		for (const auto& wait : summary.top)
			top.push_back({{"tid", wait.tid},
			               {"comm", wait.comm},
			               {"blocked_ns", std::to_string(wait.blocked_ns)},
			               {"count", std::to_string(wait.count)}});
		return {json{{"code", 0},
		             {"job", o.job_id},
		             {"capture_id", metadata_.session_id()},
		             {"generation", metadata_.process_generation()},
		             {"target_pid", o.target_pid},
		             {"host", config_.host_id},
		             {"state", o.adaptive ? telemetry.policy_state() : "BASELINE"},
		             {"config_digest", config_.digest},
		             {"sample_percent",
		              usage.sample_percent ? usage.sample_percent : config_.baseline.sample_percent},
		             {"delivery_pressure", usage.pressure},
		             {"host_budget", budget},
		             {"linux_event_limit", usage.linux_limit},
		             {"rss_bytes", usage.rss_bytes ? json(usage.rss_bytes) : json(nullptr)},
		             {"map_bytes_estimate", usage.map_bytes ? json(usage.map_bytes) : json(nullptr)},
		             {"process_cpu_cores", usage.cpu_cores >= 0 ? json(usage.cpu_cores) : json(nullptr)},
		             {"bpf_cpu_cores", usage.bpf_cores >= 0 ? json(usage.bpf_cores) : json(nullptr)},
		             {"bpf_runtime_known", usage.bpf_cores >= 0},
		             {"clock_synced", telemetry.clock_synced()},
		             {"clock_error_ns", std::to_string(telemetry.clock_error_ns())},
		             {"available_before_ms", stats.available_before_ms},
		             {"pins", stats.pins},
		             {"archived", std::to_string(stats.archived)},
		             {"etrace_recorder_bytes",
		              {{"wal", stats.wal_bytes + facts.spool_bytes()},
		               {"history", stats.history_bytes},
		               {"pinned", stats.pinned_bytes},
		               {"working", stats.working_bytes},
		               {"archive", stats.archive_bytes}}},
		             {"etrace_recorder_retained_seconds", stats.available_before_ms / 1000.0},
		             {"etrace_recorder_gap_total",
		              {{"profile", tap_.lost()},
		               {"facts", facts.losses()},
		               {"history", stats.dropped},
		               {"quarantined", stats.quarantined},
		               {"evicted", stats.evicted}}},
		             {"etrace_local_capture_total",
		              {{"triggered", plans_.triggered()},
		               {"rejected", plans_.rejected()},
		               {"published", published_.load()},
		               {"failed", failed_.load()}}},
		             {"window_end_ns", std::to_string(unix_nano(summary.end))},
		             {"batches", std::to_string(summary.batches)},
		             {"events", std::to_string(summary.events)},
		             {"samples", std::to_string(summary.samples)},
		             {"top", top}}};
	}
	if (op == "snapshot" || op == "start-capture") {
		const bool starting = op == "start-capture";
		if (starting &&
		    (body.at("profile") != "baseline" || !body.at("events_per_second").is_number_unsigned() ||
		     body.at("events_per_second") < o.events_per_second))
			return failure(3, "baseline profile outside requested budget");
		const auto before = starting ? json(0u) : body.at("before_ms");
		const auto after = body.at(starting ? "ttl_ms" : "after_ms");
		if (!before.is_number_unsigned() || !after.is_number_unsigned() || before > r.history.count() ||
		    after > 300000 || (starting && after < 1))
			return failure(2, "capture interval outside local policy");
		json constraints = json::object();
		if (starting) {
			for (const auto& [key, needed] : cost.items()) {
				if (!body.contains(key))
					continue;
				if (!body.at(key).is_number_unsigned() || body.at(key) < needed)
					return failure(3, "baseline exceeds resource ceiling");
				constraints[key] = body.at(key);
			}
			std::lock_guard lock(usage_mutex_);
			if (usage_.pressure != "normal" || usage_.host_budget.limited)
				return failure(4, "capture admission under pressure");
		}
		if (agent::freeze_state(o.kill_file) != agent::FreezeState::active || facts.saturated())
			return failure(4, "local capture unavailable under pressure");
		const auto request_id = body.at("request_id").get<std::string>();
		const auto incident = sha256_hex(recorder::scope_key(metadata_) + "/" + request_id);
		const auto binding = op + "/" + request_id + "/" + before.dump() + "/" + after.dump() +
		                     (starting ? "/" + body.at("events_per_second").dump() : "") +
		                     (constraints.empty() ? "" : "/" + constraints.dump());
		history_.pin(incident, sha256_hex(binding), milliseconds(before.get<int64_t>()),
		             milliseconds(after.get<int64_t>()));
		return {json{{"code", 0},
		             {"state", history_.status(incident)},
		             {"incident_id", incident},
		             {"revision", 1},
		             {"capture_id", metadata_.session_id()},
		             {"generation", metadata_.process_generation()},
		             {"profile", "baseline"},
		             {"budget", cost},
		             {"before_ms", before},
		             {"after_ms", after},
		             {"events_per_second", o.events_per_second}}};
	}
	if (op == "cancel") {
		const auto confirm = body.value("confirm", false);
		if (id.empty()) {
			if (confirm)
				return failure(2, "incident required for confirmed cancellation");
			plans_.cancel();
			return {json{{"code", 0}, {"state", "cancel_requested"}}};
		}
		const auto state = history_.cancel_capture(id);
		if (state == "unknown")
			return failure(2, "unknown incident id");
		return {json{{"code", 0},
		             {"incident_id", id},
		             {"revision", 1},
		             {"state", !confirm && state == "cancelled" ? "cancel_requested" : state}}};
	}
	if ((op == "read-result" || op == "read-index" || op == "get-status") && !id.empty()) {
		const auto state = history_.status(id);
		if (state == "unknown")
			return failure(2, "unknown incident id");
		if (state == "failed")
			return failure(4, "publication exhausted retry budget");
		if (state != "published")
			return {json{{"code", 0}, {"state", state}}};
		const auto limit = body.contains("limit") ? body.at("limit") : json(64u);
		if (!limit.is_number_unsigned() || limit < 1 || limit > 128)
			return failure(2, "page size must be between 1 and 128");
		auto result =
		        open_publication(r.state_dir, metadata_, id, revision.get<unsigned>(), body.value("cursor", ""),
		                         op == "read-index" ? limit.get<unsigned>() : 0);
		json reply{{"code", 0},
		           {"state", state},
		           {"incident_id", id},
		           {"revision", revision},
		           {"archive_id", result.digest}};
		if (op == "read-result")
			return {std::move(reply), std::move(result.file)};
		if (op == "read-index") {
			reply["frames"] = json::array();
			for (const auto& frame : result.frames)
				reply["frames"].push_back({{"ordinal", frame.ordinal},
				                           {"bytes", frame.bytes},
				                           {"kind", static_cast<int>(frame.kind)}});
			reply["next_cursor"] = result.next_cursor;
		}
		return {std::move(reply)};
	}
	return failure(2, "unsupported local operation");
}

void ControlServer::serve(std::stop_token stop, agent::FactRuntime& facts) {
	while (!stop.stop_requested()) {
		if (!ready(stop, socket_.get(), 200ms))
			continue;
		const int accepted = ::accept4(socket_.get(), nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC);
		if (accepted < 0) {
			if (errno == EINTR || errno == EAGAIN || errno == ECONNABORTED)
				continue;
			io::fail("accept local request");
		}
		File client(accepted);
		try {
			const auto uid = peer(accepted).uid;
			const auto& users = config_.control.allowed_uids;
			if (std::ranges::find(users, uid) == users.end()) {
				log_.warn("control peer rejected", {{"uid", uid}});
				send_packet(accepted, failure(3, "unauthorized control peer").body);
				continue;
			}
			if (!ready(stop, accepted, 500ms))
				continue;
			Response reply;
			try {
				auto body = receive(accepted, false).body;
				const auto id = body.value("request_id", "");
				if (valid_id(id))
					log_.info("local control request", {{"uid", uid}, {"request_id", id}});
				reply = handle(body, facts);
			} catch (const json::exception&) {
				reply = failure(2, "invalid control request");
			} catch (const recorder::ArchiveLimit& e) {
				reply = failure(4, e.what());
			} catch (const recorder::AccessDenied& e) {
				reply = failure(3, e.what());
			} catch (const recorder::Conflict& e) {
				reply = failure(2, e.what());
			} catch (const Error& e) {
				log_.warn("control request failed", {{"err", e}});
				reply = failure(1, "local operation failed");
			}
			send_packet(accepted, reply.body, reply.file.get());
		} catch (const Error& e) {
			log_.warn("local control channel failed", {{"err", e}});
		}
	}
}

void ControlServer::publish(std::stop_token stop, agent::FactRuntime& facts) {
	while (sleep_for(stop, 100ms)) {
		for (const auto& id : history_.ready()) {
			if (stop.stop_requested())
				return;
			try {
				std::vector<std::string> gaps;
				if (history_.status(id) == "pending") {
					const auto deadline = steady_clock::now() + 2s;
					if (!profile_barrier_.flush(stop, deadline - 1s))
						gaps.emplace_back("profile_barrier_timeout");
					const auto progress = facts.snapshot_barrier(stop, deadline);
					if (!progress.facts)
						gaps.emplace_back(progress.fact_loss ? "facts_barrier_loss"
						                                     : "facts_barrier_timeout");
					if (!progress.outcomes)
						gaps.emplace_back(progress.outcome_loss ? "outcomes_barrier_loss"
						                                        : "outcomes_barrier_timeout");
					if (stop.stop_requested())
						return;
				}
				if (facts.spool_bytes())
					gaps.emplace_back("fact_delivery_pending");
				if (facts.losses())
					gaps.emplace_back("fact_delivery_loss");
				if (tap_.lost())
					gaps.emplace_back("profile_truncated");
				history_.publish(id, gaps, seal_windows, stop);
				++published_;
				log_.info("local incident sealed", {{"incident", id}});
			} catch (const std::exception& e) {
				++failed_;
				log_.error("incident publication failed", {{"incident", id}, {"err", e}});
				if (!sleep_for(stop, 1s))
					return;
			}
		}
	}
}

}  // namespace etrace::capture
