#include "toolkit/run_inventory.h"
#include "platform/hex.h"
#include "toolkit/inventory_document.h"
#include "toolkit/replay_service.h"

namespace etrace::toolkit {
namespace {
bool matches_cuda_uuid(std::string_view nvidia, std::string_view compact) {
	if (nvidia.size() != 40 || !nvidia.starts_with("GPU-") || !is_lower_hex(compact, 32) ||
	    compact.find_first_not_of('0') == compact.npos)
		return false;
	nvidia.remove_prefix(4);
	size_t index = 0;
	for (size_t i = 0; i < nvidia.size(); ++i) {
		if (i == 8 || i == 13 || i == 18 || i == 23) {
			if (nvidia[i] != '-')
				return false;
		} else if (nvidia[i] != compact[index++]) {
			return false;
		}
	}
	return true;
}
}  // namespace

bool same_gpu(std::string_view lhs, std::string_view rhs) {
	return lhs == rhs || matches_cuda_uuid(lhs, rhs) || matches_cuda_uuid(rhs, lhs);
}

const Member& RunInventory::at(uint32_t rank) const {
	auto it = inputs.find(rank);
	if (it == inputs.end())
		throw InvalidInput("rank absent from inventory");
	return it->second;
}
RunInventory read_inventory(const std::filesystem::path& path) try {
	using inventory::decimal;
	using inventory::field;
	using inventory::rank_number;
	auto [j, digest] = inventory::read(path);
	if (j.at("schema") != "etrace.run/v1" || !j.at("expected_ranks").is_array() || j.at("expected_ranks").empty() ||
	    j.at("expected_ranks").size() > 65536 || !j.at("inputs").is_array() ||
	    j.at("inputs").size() > j.at("expected_ranks").size())
		throw InvalidInput("invalid run inventory");
	RunInventory run{field(j, "tenant"),     field(j, "job_id"),           field(j, "run_id"),
	                 field(j, "group_uuid"), field(j, "membership_epoch"), std::move(digest)};
	decimal(run.membership_epoch);
	for (auto& id : j.at("expected_ranks"))
		if (!run.expected.insert(rank_number(id)).second)
			throw InvalidInput("duplicate expected rank");
	std::set<std::string> files;
	for (auto& entry : j.at("inputs")) {
		Member m{rank_number(entry.at("rank")),
		         field(entry, "host_id"),
		         field(entry, "file"),
		         field(entry, "device", false),
		         entry.contains("device") ? decimal(field(entry, "generation")) : 0,
		         field(entry, "boot_id", false),
		         field(entry, "process_generation", false),
		         field(entry, "archive_digest", false),
		         field(entry, "authorization_ref", false)};
		std::filesystem::path name(m.file);
		if (entry.contains("generation") != entry.contains("device") ||
		    (!m.archive_digest.empty() && !is_lower_hex(m.archive_digest, 64)))
			throw InvalidInput("invalid inventory device or digest");
		if (name.is_absolute() || name.filename().empty() || name == "." ||
		    name.lexically_normal().generic_string() != m.file || m.file.find_first_of(":\\") != m.file.npos ||
		    *name.begin() == ".." || !files.insert(m.file).second || !run.expected.contains(m.rank) ||
		    !run.inputs.emplace(m.rank, m).second)
			throw InvalidInput("invalid or repeated input binding");
	}
	return run;
} catch (const nlohmann::json::exception&) {
	throw InvalidInput("invalid run inventory JSON");
}
}  // namespace etrace::toolkit
