#include "query/impact.h"

#include <algorithm>
#include <charconv>
#include <format>
#include <set>

#include "core/causality/facts.h"
#include "platform/digest.h"
#include "platform/time.h"

namespace etrace::query {
namespace {
using namespace causality;
constexpr int kJobLimit = 8;
constexpr uint32_t kPageLimit = 100;

bool allowed(const v1::ImpactRequest& request, const AccessScope* access) {
	if (request.job_ids_size() > 1 && (!access || !access->cross_job_impacts))
		return false;
	return !access || std::ranges::all_of(request.job_ids(), [&](const auto& id) { return access->allows(id); });
}

std::string receipt_id(std::string_view tenant, std::string_view principal, const std::string& digest) {
	return sha256_hex("impact-v1/" + sha256_hex(tenant) + sha256_hex(principal) + digest);
}

std::string child_id(const std::string& receipt, const std::string& job) {
	return sha256_hex("impact-job-v1/" + receipt + "/" + job);
}

v1::ImpactFilter filter_for(const v1::ImpactRequest& request) {
	v1::ImpactFilter filter;
	*filter.mutable_resource() = request.resource();
	filter.set_include_exposures(request.include_exposures());
	filter.set_input_cutoff_ns(request.input_cutoff_ns());
	return filter;
}
}  // namespace

ImpactService::ImpactService(causality::Repository& repo, std::string tenant)
    : repo_(repo), tenant_(std::move(tenant)) {}

std::string ImpactService::submit(v1::ImpactRequest request, const AccessScope* access,
                                  std::string_view principal) const {
	const auto cutoff = unix_nano(now());
	if (request.job_ids().empty() || request.job_ids_size() > kJobLimit || request.direction() != "downstream" ||
	    request.input_cutoff_ns() || request.has_index_status() || request.begin_ns() <= 0 ||
	    request.end_ns() <= request.begin_ns() || request.end_ns() > cutoff ||
	    request.begin_ns() < cutoff - 24 * kMaxWindowNs || request.end_ns() - request.begin_ns() > kMaxWindowNs ||
	    !stable(request.resource()) ||
	    (request.has_max_targets() && (!request.max_targets() || request.max_targets() > kPageLimit)))
		throw ImpactError::invalid;
	std::set<std::string> jobs;
	for (auto& job : request.job_ids())
		if (!valid_query_token(job) || !jobs.insert(job).second)
			throw ImpactError::invalid;
	if ((access && access->read_only) || !allowed(request, access))
		throw ImpactError::denied;
	request.set_input_cutoff_ns(cutoff);
	if (!request.has_max_targets())
		request.set_max_targets(kPageLimit);
	auto indexed = repo_.candidates(tenant_, request);
	std::vector<std::string> ordered;
	for (const auto& job : indexed.jobs) {
		if (!jobs.erase(job))
			throw Error("resource index outside requested scope");
		ordered.push_back(job);
	}
	auto& index = *request.mutable_index_status();
	index.set_processed_until_ns(indexed.processed_until_ns);
	for (const auto& receipt : indexed.physical_shards)
		*index.add_physical_shards() = receipt;
	for (auto shard : indexed.missing_shards)
		index.add_missing_shards(shard);
	for (const auto& boundary : indexed.boundaries)
		index.add_boundaries(boundary);
	index.set_used_fallback(!jobs.empty() || !index.boundaries().empty() || !index.missing_shards().empty() ||
	                        index.processed_until_ns() < cutoff);
	ordered.insert(ordered.end(), jobs.begin(), jobs.end());
	const auto bytes = request.SerializeAsString(), digest = sha256_hex(bytes);
	const auto id = receipt_id(tenant_, principal, digest);
	for (auto& job : ordered) {
		v1::DiagnosisRequest command;
		command.set_job_id(job);
		command.set_begin_ns(request.begin_ns());
		command.set_end_ns(request.end_ns());
		*command.mutable_impact() = filter_for(request);
		repo_.submit(tenant_, child_id(id, job), command);
	}
	repo_.save_artifact(tenant_, id, 1, 0, ArtifactKind::impact_request, {digest, bytes});
	return id;
}

ImpactPage ImpactService::read(const std::string& id, const AccessScope* access, std::string_view principal,
                               const std::string& cursor) const {
	auto rows = repo_.artifacts(tenant_, id, 1, 0, ArtifactKind::impact_request, 2);
	ImpactPage page;
	auto& request = page.request;
	if (rows.size() != 1 || receipt_id(tenant_, principal, rows.front().digest) != id ||
	    !request.ParseFromString(rows.front().data) || !request.max_targets() ||
	    request.max_targets() > kPageLimit || !allowed(request, access))
		throw ImpactError::missing;
	page.status = "COMPLETE";
	size_t offset = 0, start = 0;
	constexpr size_t prefix_size = 8;
	if (!cursor.empty()) {
		if (cursor.size() != 64)
			throw ImpactError::cursor;
		const auto* end = cursor.data() + prefix_size;
		const auto parsed = std::from_chars(cursor.data(), end, start, 16);
		if (parsed.ec != std::errc{} || parsed.ptr != end || !start || start % request.max_targets())
			throw ImpactError::cursor;
	}
	std::string publications = sha256_hex(principal) + id;
	std::set<std::string> topology, boundaries;
	const auto filter = filter_for(request).SerializeAsString();
	for (const auto& job : request.job_ids()) {
		const auto child = child_id(id, job);
		// Pending jobs have no visible revision yet. Published impact jobs are immutable at revision one.
		auto report = repo_.diagnosis(tenant_, child);
		if (!report || report->tenant() != tenant_ || report->job_id() != job)
			throw ImpactError::missing;
		publications += sha256_hex(child + sha256_hex(report->status()) + report->snapshot_ref());
		if (!report->graph_revision()) {
			if (report->status() == "FAILED" || report->status() == "CANCELLED") {
				boundaries.insert("job_" + report->status());
				page.status = "PARTIAL";
				continue;
			}
			if (!cursor.empty())
				throw ImpactError::cursor;
			page.status = report->status() == "RETRYING" ? "RETRYING" : "RUNNING";
			page.targets.clear();
			page.next_cursor.clear();
			return page;
		}
		const auto& summary = report->impact_summary();
		if (report->graph_revision() != 1 || report->snapshot_ref().empty() ||
		    summary.filter().SerializeAsString() != filter)
			throw Error("impact publication mismatch");
		if (report->status() != "COMPLETE")
			page.status = "PARTIAL";
		boundaries.insert(report->unknown_reasons().begin(), report->unknown_reasons().end());
		for (const auto& b : report->boundaries())
			boundaries.insert(b.reason());
		topology.insert(summary.topology_refs().begin(), summary.topology_refs().end());
		for (auto& target : summary.targets()) {
			if (offset++ >= start && page.targets.size() < request.max_targets())
				page.targets.push_back({job, child, report->snapshot_ref(), target});
		}
	}
	// A cancellation can shift later jobs even though each published revision is immutable.
	auto cursor_for = [&](size_t index) {
		const auto prefix = std::format("{:08x}", index);
		return prefix + sha256_hex(publications + prefix).substr(prefix_size);
	};
	if (!cursor.empty() && (start >= offset || cursor_for(start) != cursor))
		throw ImpactError::cursor;
	if (start + page.targets.size() < offset)
		page.next_cursor = cursor_for(start + page.targets.size());
	page.boundaries.assign(boundaries.begin(), boundaries.end());
	page.topology.assign(topology.begin(), topology.end());
	return page;
}
}  // namespace etrace::query
