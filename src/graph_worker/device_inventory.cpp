#include "graph_worker/device_inventory.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <map>
#include <nlohmann/json.hpp>
#include "causality/partition/collective_reduction.h"
#include "causality/solver_policy.h"
#include "graph_worker/publication.h"
#include "platform/digest.h"
#include "platform/error.h"
#include "platform/hex.h"

namespace etrace::causality {
namespace {
using Json = nlohmann::json;
struct Handle {
	explicit Handle(int value) : fd(value) {}
	Handle(const Handle&) = delete;
	Handle& operator=(const Handle&) = delete;
	~Handle() {
		if (fd >= 0)
			::close(fd);
	}
	int fd;
};
std::string read_journal(const std::string& directory, const std::string& name) {
	Handle root(::open(directory.c_str(), O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW | O_RDONLY));
	struct stat st{};
	if (directory.empty() || directory.front() != '/' || root.fd < 0 || ::fstat(root.fd, &st) ||
	    st.st_uid != ::geteuid() || (st.st_mode & 07777) != 0700)
		throw Error("invalid inventory directory");
	Handle file(::openat(root.fd, name.c_str(), O_RDONLY | O_NONBLOCK | O_NOFOLLOW | O_CLOEXEC));
	if (file.fd < 0 && errno == ENOENT)
		return {};
	if (file.fd < 0 || ::fstat(file.fd, &st) || !S_ISREG(st.st_mode) || st.st_nlink != 1 ||
	    st.st_uid != ::geteuid() || (st.st_mode & 07777) != 0600 || st.st_size <= 0 || st.st_size > 8 * 1024 * 1024)
		throw Error("invalid inventory journal");
	std::string data(static_cast<size_t>(st.st_size), 0);
	size_t pos = 0;
	while (pos < data.size()) {
		auto n = ::read(file.fd, data.data() + pos, data.size() - pos);
		if (n < 0 && errno == EINTR)
			continue;
		if (n <= 0)
			throw Error("incomplete inventory journal");
		pos += static_cast<size_t>(n);
	}
	return data;
}
uint64_t number(const Json& row, const char* field) {
	const auto& value = row.at(field);
	if (!value.is_number_unsigned() || !value.get<uint64_t>())
		throw Error("invalid inventory counter");
	return value.get<uint64_t>();
}
DeviceSource registration(const Json& row) {
	DeviceSource d;
	d.job = row.at("job");
	d.device = row.at("device");
	d.host = row.at("host");
	d.source = row.at("source");
	d.attestor = row.at("attestor");
	d.epoch = number(row, "epoch");
	d.generation = number(row, "generation");
	d.sharing = row.at("sharing");
	d.heartbeat_ttl_ns = number(row, "heartbeat_ttl_ns");
	d.owner_begin_ns = number(row, "owner_begin_ns");
	d.owner_end_ns = number(row, "owner_end_ns");
	if (d.attestor.size() != 136 || d.attestor[71] != '.' ||
	    !is_lower_hex(std::string_view(d.attestor).substr(7, 64), 64) ||
	    !is_lower_hex(std::string_view(d.attestor).substr(72), 64))
		throw Error("invalid device principal");
	if (row.contains("physical_device")) {
		d.physical_device = row.at("physical_device");
		d.physical_generation = number(row, "physical_generation");
	}
	const auto& ids = row.at("contexts");
	if (!ids.is_array() || ids.size() > 256)
		throw Error("invalid inventory contexts");
	for (const auto& id : ids) {
		if (!id.is_number_unsigned() || id.get<uint64_t>() > UINT32_MAX)
			throw Error("invalid inventory context");
		d.contexts.push_back(id.get<uint32_t>());
	}
	return d;
}
}  // namespace
std::vector<DeviceSource> inventory_at(const std::string& directory, std::string_view tenant,
                                       const v1::DiagnosisRequest& request, int64_t cutoff,
                                       std::vector<DeviceSource> sources, const SolveBudget* page_limits) {
	const auto& job = request.job_id();
	auto raw = read_journal(directory, sha256_hex(std::string(tenant) + char(0) + job) + ".json");
	if (raw.empty())
		return sources;
	try {
		auto doc = Json::parse(raw, [](int depth, Json::parse_event_t, Json&) {
			if (depth > 10)
				throw Error("inventory nesting limit");
			return true;
		});
		const auto& frames = doc.at("frames");
		if (doc.at("tenant") != tenant || doc.at("job") != job || number(doc, "version") != 1 ||
		    !frames.is_array() || frames.size() > 4096 || cutoff <= 0)
			throw Error("incompatible inventory");
		using Key = std::pair<std::string, std::string>;
		std::map<Key, std::map<uint64_t, uint64_t>> windows;
		const size_t limit = page_limits ? std::clamp(page_limits->max_events, kDeviceSourceLimit,
		                                              partition::max_shards * kDeviceSourceLimit)
		                                 : kDeviceSourceLimit;
		for (const auto& frame : frames) {
			if (page_limits && page_limits->interrupted())
				throw PublicationError("inventory_interrupted", true);
			auto begin = number(frame, "begin"), end = number(frame, "end");
			if (begin >= end || end > INT64_MAX || number(frame, "epoch") == 0)
				throw Error("invalid inventory interval");
			if (number(frame, "published_ns") > static_cast<uint64_t>(cutoff) ||
			    static_cast<int64_t>(end) <= request.begin_ns() ||
			    static_cast<int64_t>(begin) >= request.end_ns())
				continue;
			const auto& rows = frame.at("sources");
			if (!rows.is_array() || rows.empty() || rows.size() > kDeviceSourceLimit)
				throw Error("invalid inventory size");
			Key owner;
			for (const auto& row : rows) {
				auto d = registration(row);
				if (owner.first.empty())
					owner = {d.host, d.device};
				if (d.job != job || d.host != owner.first || d.device != owner.second ||
				    d.owner_begin_ns < begin || d.owner_end_ns > end ||
				    !d.attestor.starts_with("owners-") || d.sharing.empty())
					throw Error("inventory scope mismatch");
				if (static_cast<int64_t>(d.owner_end_ns) > request.begin_ns() &&
				    static_cast<int64_t>(d.owner_begin_ns) < request.end_ns()) {
					if (sources.size() >= limit)
						throw PublicationError("device_registry_limit");
					sources.push_back(std::move(d));
				}
			}
			auto& spans = windows[owner];
			auto next = spans.lower_bound(begin);
			if ((next != spans.end() && next->first < end) ||
			    (next != spans.begin() && std::prev(next)->second > begin))
				throw Error("overlapping inventory frames");
			spans.emplace_hint(next, begin, end);
		}
		if (page_limits && sources.size() > kDeviceSourceLimit) {
			const auto status = partition::partition_inventory(sources, *page_limits).status;
			if (status == partition::Status::interrupted)
				throw PublicationError("inventory_interrupted", true);
			if (status == partition::Status::incomplete)
				throw PublicationError("device_registry_limit");
			if (status != partition::Status::ok)
				throw PublicationError("device_registry_conflict");
		} else if (!device_source_error(sources).empty())
			throw PublicationError("device_registry_conflict");
		return sources;
	} catch (const Json::exception&) {
		throw Error("malformed inventory journal");
	}
}
}  // namespace etrace::causality
