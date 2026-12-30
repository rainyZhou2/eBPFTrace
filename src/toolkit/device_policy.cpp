#include "toolkit/device_policy.h"

#include <algorithm>
#include "causality/solver_policy.h"
#include "platform/hex.h"
#include "toolkit/inventory_document.h"
#include "toolkit/replay_service.h"

namespace etrace::toolkit {
namespace {
using inventory::field;
using Json = nlohmann::json;

void check_keys(const Json& object, std::initializer_list<std::string_view> allowed) {
	if (!object.is_object())
		throw InvalidInput("expected device policy object");
	for (const auto& item : object.items())
		if (std::ranges::find(allowed, item.key()) == allowed.end())
			throw InvalidInput("unexpected device policy field");
}

causality::DeviceSource registration(const Json& row, const std::string& job) {
	check_keys(row, {"host", "device", "generation", "source", "epoch", "attestor", "contexts", "physical_device",
	                 "physical_generation", "sharing", "heartbeat_ttl_ns", "owner_begin_ns", "owner_end_ns"});
	causality::DeviceSource source;
	source.job = job;
	source.host = field(row, "host");
	source.device = field(row, "device");
	source.generation = inventory::decimal(field(row, "generation"));
	source.source = field(row, "source");
	source.epoch = inventory::decimal(field(row, "epoch"));
	source.attestor = field(row, "attestor");
	source.sharing = field(row, "sharing", false);
	if (row.contains("physical_device") || row.contains("physical_generation")) {
		source.physical_device = field(row, "physical_device");
		source.physical_generation = inventory::decimal(field(row, "physical_generation"));
	}
	if (row.contains("owner_begin_ns") || row.contains("owner_end_ns")) {
		source.owner_begin_ns = inventory::decimal(field(row, "owner_begin_ns"));
		source.owner_end_ns = inventory::decimal(field(row, "owner_end_ns"));
	}
	if (row.contains("heartbeat_ttl_ns"))
		source.heartbeat_ttl_ns = inventory::decimal(field(row, "heartbeat_ttl_ns"));
	const auto& contexts = row.at("contexts");
	if (!contexts.is_array() || contexts.empty() || contexts.size() > 256)
		throw InvalidInput("expected 1 to 256 CUDA contexts");
	for (const auto& id : contexts) {
		if (!id.is_number_unsigned() || id.get<uint64_t>() > UINT32_MAX)
			throw InvalidInput("invalid CUDA context id");
		source.contexts.push_back(id.get<uint32_t>());
	}
	return source;
}
}  // namespace

std::vector<causality::DeviceSource> read_device_policy(const std::filesystem::path& path, std::string_view digest,
                                                        const recorder::ArchiveReader& reader) {
	if (path.empty() || !is_lower_hex(digest, 64))
		throw InvalidInput("device policy requires a file and pinned SHA-256");
	try {
		const auto document = inventory::read(path, digest);
		const auto& root = document.body;
		const auto& meta = reader.metadata();
		check_keys(root, {"schema", "tenant", "job_id", "archive_id", "sources"});
		if (field(root, "schema") != "etrace.device-policy/v1" || field(root, "archive_id") != reader.id() ||
		    field(root, "tenant") != meta.tenant() || field(root, "job_id") != meta.job_id())
			throw InvalidInput("device policy schema or archive scope mismatch");
		const auto& sources = root.at("sources");
		if (!sources.is_array() || sources.empty() || sources.size() > causality::kDeviceSourceLimit)
			throw InvalidInput("invalid device policy source count");
		std::vector<causality::DeviceSource> result;
		for (const auto& row : sources)
			result.push_back(registration(row, meta.job_id()));
		if (auto error = causality::device_source_error(result); !error.empty())
			throw InvalidInput(std::string(error));
		return result;
	} catch (const Json::exception&) {
		throw InvalidInput("malformed device policy");
	}
}
}  // namespace etrace::toolkit
