#include "publisher.h"

#include <fcntl.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <unistd.h>
#include <array>
#include <charconv>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <random>
#include <set>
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
	const auto groups = data.size() / 3 + (data.size() % 3 != 0);
	if (groups > out.max_size() / 4)
		throw std::length_error("identity too large");
	out.reserve(groups * 4);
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

Json sdk_document(const char* name, size_t limit, std::string fallback) {
	const auto path = std::getenv(name) ? env(name) : std::move(fallback);
	if (path.empty())
		return {};
	if (path.front() != '/')
		throw std::invalid_argument(name);
	struct File {
		int fd;
		~File() {
			if (fd >= 0)
				::close(fd);
		}
	} file{::open(path.c_str(), O_RDONLY | O_NONBLOCK | O_NOFOLLOW | O_CLOEXEC)};
	struct stat st{};
	if (file.fd < 0 || fstat(file.fd, &st) || !S_ISREG(st.st_mode) || (st.st_mode & 0022) ||
	    (st.st_uid && st.st_uid != geteuid()) || st.st_size <= 0 || static_cast<uint64_t>(st.st_size) > limit)
		throw std::invalid_argument(name);
	std::string data(static_cast<size_t>(st.st_size), '\0');
	for (size_t pos = 0; pos < data.size();) {
		const auto n = ::read(file.fd, data.data() + pos, data.size() - pos);
		if (n <= 0)
			throw std::invalid_argument(name);
		pos += static_cast<size_t>(n);
	}
	return Json::parse(data, [](int depth, Json::parse_event_t, Json&) {
		if (depth > 16)
			throw std::invalid_argument("SDK configuration nesting");
		return true;
	});
}

uint64_t json_uint(const Json& field) {
	if (field.is_number_unsigned())
		return field.get<uint64_t>();
	const auto& value = field.get_ref<const std::string&>();
	uint64_t result = 0;
	const auto [end, error] = std::from_chars(value.data(), value.data() + value.size(), result);
	if (error != std::errc{} || end != value.data() + value.size())
		throw std::invalid_argument("invalid unsigned SDK field");
	return result;
}

bool supports(unsigned tag) noexcept {
	try {
		const auto* name = tag == 32 && std::getenv("ETRACE_COVERAGE_CAPABILITIES_FILE")
		                           ? "ETRACE_COVERAGE_CAPABILITIES_FILE"
		                           : "ETRACE_CAPABILITIES_FILE";
		const auto doc = sdk_document(name, 65536, env("ETRACE_FACT_SOCKET") + ".capabilities");
		const auto& tags = doc.at("payload_tags");
		if (!doc.at("contract_revision").is_number_unsigned() || doc.at("contract_revision") != 1 ||
		    !tags.is_array() || tags.size() > 64)
			return false;
		bool found = false;
		for (const auto& item : tags) {
			if (!item.is_number_unsigned())
				return false;
			found |= item == tag;
		}
		return found;
	} catch (...) {
		return false;
	}
}

DeviceCatalog load_device_catalog() {
	const auto doc = sdk_document("ETRACE_DEVICE_MAP_FILE", 1 << 20);
	if (doc.is_null())
		return {};
	const auto& devices = doc.at("devices");
	if (doc.at("job_id") != env("ETRACE_JOB_ID") || doc.at("host_id") != env("ETRACE_HOST_ID") ||
	    env("ETRACE_HOST_ID").empty() || !devices.is_array() || devices.size() > 1024)
		throw std::invalid_argument("invalid device catalog");
	auto valid = [](const std::string& value) {
		return value.size() == 32 && value.find_first_not_of('0') != std::string::npos &&
		       value.find_first_not_of("0123456789abcdef") == std::string::npos;
	};
	DeviceCatalog result;
	std::set<std::string> sources;
	for (const auto& row : devices) {
		const auto uuid = row.at("uuid").get<std::string>();
		DeviceRegistration entry;
		entry.physical_uuid = row.value("physical_uuid", uuid);
		entry.generation = json_uint(row.at("generation"));
		entry.physical_generation =
		        uuid == entry.physical_uuid ? entry.generation : json_uint(row.at("physical_generation"));
		if (row.contains("source")) {
			entry.source = row.at("source").get<std::string>();
			entry.epoch = json_uint(row.at("epoch"));
			if (!entry.epoch || entry.source.empty() || entry.source.size() > 256 ||
			    !sources.insert(entry.source).second)
				throw std::invalid_argument("invalid device source");
		}
		if (!valid(uuid) || !valid(entry.physical_uuid) || !entry.generation || !entry.physical_generation ||
		    !result.emplace(uuid, std::move(entry)).second)
			throw std::invalid_argument("invalid device registration");
	}
	return result;
}

void assign_json_text(Json& field, std::string_view value) {
	if (auto* text = field.get_ptr<std::string*>())
		text->assign(value);
	else
		field = std::string(value);
}

namespace {
PublisherEndpoint environment_endpoint(bool background_yield) {
	PublisherEndpoint endpoint{env("ETRACE_FACT_SOCKET"), env("ETRACE_HOST_ID"), env("ETRACE_JOB_ID"),
	                           setting("ETRACE_CLOCK_ERROR_NS"), false};
	if (background_yield && !endpoint.path.empty()) {
		try {
			const auto doc =
			        sdk_document("ETRACE_CAPABILITIES_FILE", 65536, endpoint.path + ".capabilities");
			endpoint.receipts =
			        doc.is_object() && doc.contains("stream_receipts") && doc.at("stream_receipts") == 1;
		} catch (const std::exception&) {
			endpoint.receipts = false;
		}
	}
	return endpoint;
}
}  // namespace

Publisher::Publisher(std::string provider, bool background_yield, std::string instance)
    : Publisher(std::move(provider), environment_endpoint(background_yield), background_yield, std::move(instance)) {}

Publisher::Publisher(std::string provider, const PublisherEndpoint& endpoint, bool background_yield,
                     std::string instance)
    : provider_(std::move(provider)),
      host_(endpoint.host),
      job_(endpoint.job),
      error_(endpoint.clock_error_ns),
      pid_(getpid()),
      background_yield_(background_yield),
      receipts_(endpoint.receipts) {
	const auto& path = endpoint.path;
	if (path.empty() || path.front() != '/' || path.size() >= sizeof(address_.sun_path) ||
	    path.find('\0') != std::string::npos || job_.empty() || job_.size() > 256 || host_.size() > 256 ||
	    error_ > INT64_MAX - unix_ns())
		throw std::invalid_argument("invalid fact socket configuration");
	if (instance.empty()) {
		std::random_device random;
		char hex[33];
		if (std::snprintf(hex, sizeof(hex), "%08x%08x%08x%08x", random(), random(), random(), random()) != 32)
			throw std::runtime_error("invalid random source instance");
		instance = hex;
	}
	if (instance.size() > 256)
		throw std::invalid_argument("invalid source instance");
	instance_ = std::move(instance);
	address_.sun_family = AF_UNIX;
	std::memcpy(address_.sun_path, path.c_str(), path.size() + 1);
	fd_ = socket(AF_UNIX, SOCK_DGRAM | SOCK_CLOEXEC | SOCK_NONBLOCK, 0);
	if (fd_ < 0)
		throw std::system_error(errno, std::generic_category(), "fact socket");
	const int sndbuf = 4 * 1024 * 1024;
	(void)setsockopt(fd_, SOL_SOCKET, SO_SNDBUF, &sndbuf, sizeof(sndbuf));
	pulse();
}

bool Publisher::pulse(bool final) noexcept {
	if (!receipts_ || closed_)
		return true;
	if (pid_ != getpid())
		return false;
	try {
		const auto data = "ETRACE/1 " + Json{{"host", host_},
		                                     {"job", job_},
		                                     {"source", instance_},
		                                     {"provider", provider_},
		                                     {"pulse", ++pulse_},
		                                     {"closed", final},
		                                     {"first", sequence_ ? 1 : 0},
		                                     {"last", sequence_},
		                                     {"watermark", sequence_},
		                                     {"sent", sent_},
		                                     {"dropped", sequence_ - sent_}}
		                                        .dump();
		for (int retry = 0;; ++retry) {
			const auto n = sendto(fd_, data.data(), data.size(), MSG_DONTWAIT | MSG_NOSIGNAL,
			                      reinterpret_cast<const sockaddr*>(&address_), sizeof(address_));
			if (n == static_cast<ssize_t>(data.size())) {
				closed_ = final;
				return true;
			}
			if ((!final && pulse_ != 1) || !background_yield_ || retry >= 24 || n >= 0 ||
			    (errno != EAGAIN && errno != EWOULDBLOCK && errno != ENOBUFS && errno != EINTR))
				break;
			std::this_thread::sleep_for(std::chrono::microseconds(200));
		}
	} catch (...) {
		++receipt_errors_;
		return false;
	}
	++receipt_errors_;
	return false;
}

Publisher::~Publisher() {
	pulse(true);
	if (fd_ >= 0)
		close(fd_);
}

Json identity(std::string_view kind, std::string_view value, uint64_t generation, std::string_view scope) {
	Json resource = Json::object();
	resource.emplace("kind", kind);
	resource.emplace("opaque_id", base64(value));
	resource.emplace("scope", scope);
	resource.emplace("generation", generation);
	resource.emplace("partial", generation == 0);
	return resource;
}
Json Publisher::thread(uint32_t pid, uint32_t tid) const {
	// TIDs can be reused after thread exit, even while the same process is still publishing.
	uint64_t start = 0;
	const auto path = "/proc/" + std::to_string(pid) + "/task/" + std::to_string(tid) + "/stat";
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
						auto [ptr, ec] = std::from_chars(view.data(), view.data() + end, ticks);
						ok = (ec == std::errc{} && ptr == view.data() + end);
						break;
					}
					view.remove_prefix(end);
				}
				const long hz = sysconf(_SC_CLK_TCK);
				if (ok && hz > 0) {
					const auto uhz = static_cast<uint64_t>(hz);
					start = (ticks / uhz) * 1000000000ull + ((ticks % uhz) * 1000000000ull) / uhz;
				}
			}
		}
	}
	return identity("thread", std::to_string(pid) + ":" + std::to_string(tid), start, host_);
}
Json Publisher::stamp(uint64_t ns) const {
	return stamp(ns, "unix", error_);
}
Json Publisher::stamp(uint64_t ns, std::string_view domain, uint64_t uncertainty_ns) const {
	if (!ns || uncertainty_ns > INT64_MAX || ns > INT64_MAX - uncertainty_ns)
		throw std::invalid_argument("invalid provider timestamp");
	Json result = Json::object();
	result.emplace("raw_ns", ns);
	result.emplace("domain", domain);
	result.emplace("normalized_ns", ns);
	result.emplace("uncertainty_ns", uncertainty_ns);
	result.emplace("calibration_epoch", 1);
	return result;
}
bool Publisher::send(Json event, uint64_t ns) noexcept {
	return send_event(event, ns);
}
bool Publisher::send_stamped(Json& event) noexcept {
	return send_event(event, 0);
}
bool Publisher::send_event(Json& event, uint64_t ns) noexcept {
	if (closed_ || sequence_ == UINT64_MAX) {
		++dropped_;
		return false;
	}
	++sequence_;
	try {
		auto& id = event["id"];
		if (id.size() != 2 || !id.contains("source_instance") || !id.contains("sequence"))
			id = Json::object();
		assign_json_text(id["source_instance"], instance_);
		id["sequence"] = sequence_;
		if (!event.contains("stamp"))
			event["stamp"] = stamp(ns);
		assign_json_text(event["host_id"], host_);
		assign_json_text(event["job_id"], job_);
		event["schema_version"] = 1;
		assign_json_text(event["provider"], provider_);
		auto bytes = event.dump();
		if (pid_ == getpid() && bytes.size() <= 65536) {
			const int max_attempts = background_yield_ ? 33 : 1;
			for (int attempt = 0; attempt < max_attempts; ++attempt) {
				const ssize_t rc =
				        sendto(fd_, bytes.data(), bytes.size(), MSG_DONTWAIT | MSG_NOSIGNAL,
				               reinterpret_cast<const sockaddr*>(&address_), sizeof(address_));
				if (rc == static_cast<ssize_t>(bytes.size())) {
					++sent_;
					return true;
				}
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
	if (closed_ || count >= UINT64_MAX - sequence_) {
		// No sequence remains for a gap. Never seal this stream with a clean watermark.
		closed_ = true;
		++dropped_;
		return;
	}
	gaps_ += count;
	auto first = sequence_ + 1;
	sequence_ += count;
	try {
		send({{"gap", {{"first_missing", first}, {"last_missing", sequence_}, {"reason", reason}}}}, unix_ns());
	} catch (...) {
		++dropped_;
	}
}
}  // namespace etrace::sdk
