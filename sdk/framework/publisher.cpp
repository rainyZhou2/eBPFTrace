#include "publisher.h"

#include <sys/socket.h>
#include <unistd.h>
#include <charconv>
#include <chrono>
#include <cstring>
#include <format>
#include <fstream>
#include <random>
#include <sstream>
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

Publisher::Publisher(std::string provider)
    : provider_(std::move(provider)),
      host_(env("ETRACE_HOST_ID")),
      job_(env("ETRACE_JOB_ID")),
      error_(setting("ETRACE_CLOCK_ERROR_NS")),
      pid_(getpid()) {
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
	uint64_t start = 0;
	std::ifstream file(std::format("/proc/{}/task/{}/stat", pid, tid));
	std::string row;
	if (std::getline(file, row)) {
		auto pos = row.rfind(')');
		if (pos != std::string::npos) {
			std::istringstream fields(row.substr(pos + 1));
			std::string ignored;
			for (int i = 3; i < 22; ++i)
				fields >> ignored;
			uint64_t ticks;
			const long hz = sysconf(_SC_CLK_TCK);
			if ((fields >> ticks) && hz > 0)
				start = ticks / hz * 1000000000ull + (ticks % hz) * 1000000000ull / hz;
		}
	}
	return identity("thread", std::format("{}:{}", pid, tid), start, host_);
}
Json Publisher::stamp(uint64_t ns) const {
	if (!ns || ns > INT64_MAX - error_)
		throw std::invalid_argument("invalid provider timestamp");
	return {{"raw_ns", ns},
	        {"domain", "unix"},
	        {"normalized_ns", ns},
	        {"uncertainty_ns", error_},
	        {"calibration_epoch", 1}};
}
bool Publisher::send(Json event, uint64_t ns) noexcept {
	++sequence_;
	try {
		event["id"] = {{"source_instance", instance_}, {"sequence", sequence_}};
		event["stamp"] = stamp(ns);
		event["host_id"] = host_;
		event["job_id"] = job_;
		event["schema_version"] = 1;
		event["provider"] = provider_;
		auto bytes = event.dump();
		if (pid_ == getpid() && bytes.size() <= 65536 &&
		    sendto(fd_, bytes.data(), bytes.size(), MSG_DONTWAIT | MSG_NOSIGNAL,
		           reinterpret_cast<const sockaddr*>(&address_),
		           sizeof(address_)) == static_cast<ssize_t>(bytes.size()))
			return true;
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
