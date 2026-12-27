#include "publisher.h"

#include <fcntl.h>
#include <sys/socket.h>
#include <unistd.h>
#include <array>
#include <charconv>
#include <chrono>
#include <cstring>
#include <format>
#include <map>
#include <random>
#include <stdexcept>

namespace etrace::sdk {
namespace {
std::string env(const char* key) {
	const char* value = std::getenv(key);
	if (!value)
		return {};
	if (std::strlen(value) > 256)
		throw std::invalid_argument(key);
	return value;
}
std::string base64(std::string_view data) {
	constexpr char alphabet[] = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
	std::string out;
	uint32_t bits = 0;
	int available = 0;
	for (unsigned char byte : data) {
		bits = (bits << 8) | byte;
		available += 8;
		while (available >= 6) {
			available -= 6;
			out.push_back(alphabet[(bits >> available) & 63]);
		}
	}
	if (available)
		out.push_back(alphabet[(bits << (6 - available)) & 63]);
	while (out.size() % 4)
		out.push_back('=');
	return out;
}
}  // namespace

uint64_t unix_ns() noexcept {
	using namespace std::chrono;
	return duration_cast<nanoseconds>(system_clock::now().time_since_epoch()).count();
}

uint64_t setting(const char* key) {
	auto value = env(key);
	uint64_t result = 0;
	auto [end, error] = std::from_chars(value.data(), value.data() + value.size(), result);
	if (error != std::errc{} || end != value.data() + value.size())
		throw std::invalid_argument(key);
	return result;
}

Publisher::Publisher(std::string provider, bool background_yield)
    : provider_(std::move(provider)),
      host_(env("ETRACE_HOST_ID")),
      job_(env("ETRACE_JOB_ID")),
      error_(setting("ETRACE_CLOCK_ERROR_NS")),
      pid_(getpid()),
      background_yield_(background_yield) {
	auto path = env("ETRACE_FACT_SOCKET");
	if (path.empty() || path.front() != '/' || path.size() >= sizeof(address_.sun_path) || job_.empty() ||
	    error_ > INT64_MAX - unix_ns())
		throw std::invalid_argument("invalid fact socket configuration");
	std::random_device random;
	instance_ = std::format("{:08x}{:08x}{:08x}{:08x}", random(), random(), random(), random());
	address_.sun_family = AF_UNIX;
	std::memcpy(address_.sun_path, path.c_str(), path.size() + 1);
	fd_ = socket(AF_UNIX, SOCK_DGRAM | SOCK_CLOEXEC | SOCK_NONBLOCK, 0);
	if (fd_ < 0)
		throw std::system_error(errno, std::generic_category(), "fact socket");
	const int sndbuf = 4 * 1024 * 1024;
	(void)setsockopt(fd_, SOL_SOCKET, SO_SNDBUF, &sndbuf, sizeof(sndbuf));
}
Publisher::~Publisher() {
	if (fd_ >= 0)
		close(fd_);
}

Json identity(std::string_view kind, std::string_view value, uint64_t generation, std::string_view scope) {
	return {{"kind", kind},
	        {"opaque_id", base64(value)},
	        {"scope", scope},
	        {"generation", generation},
	        {"partial", generation == 0}};
}
Json Publisher::thread(uint32_t pid, uint32_t tid) const {
	static std::mutex cache_mu;
	static std::map<std::pair<uint32_t, uint32_t>, uint64_t> start_cache;
	uint64_t start = 0;
	bool cached = false;
	{
		std::lock_guard lock(cache_mu);
		if (auto it = start_cache.find({pid, tid}); it != start_cache.end()) {
			start = it->second;
			cached = true;
		}
	}
	if (!cached) {
		const auto path = std::format("/proc/{}/task/{}/stat", pid, tid);
		const int sfd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
		if (sfd >= 0) {
			std::array<char, 1024> buf{};
			const ssize_t n = ::read(sfd, buf.data(), buf.size());
			::close(sfd);
			if (n > 0) {
				std::string_view view(buf.data(), static_cast<size_t>(n));
				if (const auto pos = view.rfind(')'); pos != std::string_view::npos) {
					view.remove_prefix(pos + 1);
					uint64_t ticks = 0;
					bool ok = false;
					for (int field = 3; field <= 22; ++field) {
						while (!view.empty() && (view.front() == ' ' || view.front() == '\t'))
							view.remove_prefix(1);
						size_t end = 0;
						while (end < view.size() && view[end] != ' ' && view[end] != '\t' &&
						       view[end] != '\n')
							++end;
						if (end == 0)
							break;
						if (field == 22) {
							auto [ptr, ec] = std::from_chars(view.data(), view.data() + end,
							                                 ticks);
							ok = (ec == std::errc{} && ptr == view.data() + end);
							break;
						}
						view.remove_prefix(end);
					}
					const long hz = sysconf(_SC_CLK_TCK);
					if (ok && hz > 0) {
						const auto uhz = static_cast<uint64_t>(hz);
						start = (ticks / uhz) * 1000000000ull +
						        ((ticks % uhz) * 1000000000ull) / uhz;
					}
				}
			}
		}
		if (start > 0) {
			std::lock_guard lock(cache_mu);
			if (start_cache.size() >= 4096)
				start_cache.clear();
			start_cache[{pid, tid}] = start;
		}
	}
	return identity("thread", std::format("{}:{}", pid, tid), start, host_);
}
Json Publisher::stamp(uint64_t ns) const {
	return stamp(ns, "unix", error_);
}
Json Publisher::stamp(uint64_t ns, std::string_view domain, uint64_t uncertainty_ns) const {
	if (!ns || uncertainty_ns > INT64_MAX || ns > INT64_MAX - uncertainty_ns)
		throw std::invalid_argument("invalid provider timestamp");
	return {{"raw_ns", ns},
	        {"domain", domain},
	        {"normalized_ns", ns},
	        {"uncertainty_ns", uncertainty_ns},
	        {"calibration_epoch", 1}};
}
bool Publisher::send(Json event, uint64_t ns) noexcept {
	++sequence_;
	try {
		event["id"] = {{"source_instance", instance_}, {"sequence", sequence_}};
		if (!event.contains("stamp"))
			event["stamp"] = stamp(ns);
		event["host_id"] = host_;
		event["job_id"] = job_;
		event["schema_version"] = 1;
		event["provider"] = provider_;
		auto bytes = event.dump();
		if (pid_ == getpid() && bytes.size() <= 65536) {
			const int max_attempts = background_yield_ ? 33 : 1;
			for (int attempt = 0; attempt < max_attempts; ++attempt) {
				const ssize_t rc = sendto(fd_, bytes.data(), bytes.size(), MSG_DONTWAIT | MSG_NOSIGNAL,
				                          reinterpret_cast<const sockaddr*>(&address_), sizeof(address_));
				if (rc == static_cast<ssize_t>(bytes.size()))
					return true;
				if (rc < 0 && errno == EINTR)
					continue;
				if (!background_yield_ || attempt + 1 >= max_attempts ||
				    (errno != EAGAIN && errno != EWOULDBLOCK && errno != ENOBUFS))
					break;
				std::this_thread::sleep_for(std::chrono::microseconds(200));
			}
		}
	} catch (...) {
		++dropped_;
		return false;
	}
	++dropped_;
	return false;
}
void Publisher::gap(uint64_t count, std::string_view reason) noexcept {
	if (!count)
		return;
	auto first = sequence_ + 1;
	sequence_ += count;
	try {
		send({{"gap", {{"first_missing", first}, {"last_missing", sequence_}, {"reason", reason}}}}, unix_ns());
	} catch (...) {
		++dropped_;
	}
}
}  // namespace etrace::sdk
