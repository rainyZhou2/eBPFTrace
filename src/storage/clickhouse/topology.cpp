#include <algorithm>
#include <memory>
#include <set>

#include <clickhouse/error_codes.h>
#include <clickhouse/exceptions.h>

#include "core/causality/facts.h"
#include "platform/digest.h"
#include "storage/clickhouse/detail.h"

namespace etrace::storage::clickhouse {
namespace {
namespace v1 = causality::v1;
using causality::has_resource;
using causality::key;

bool matches(const v1::Event& event, const v1::ImpactRequest& request) {
	const auto resource = key(request.resource());
	if (event.has_topology_binding()) {
		const auto& b = event.topology_binding();
		return b.observed_at_ns() <= request.input_cutoff_ns() && b.valid_from_ns() < request.end_ns() &&
		       b.valid_until_ns() > request.begin_ns() &&
		       (key(b.resource_a()) == resource || key(b.resource_b()) == resource);
	}
	if (event.has_storage_io())
		return event.storage_io().phase() == v1::StorageIO::DEVICE_SERVICE &&
		       has_resource(event, request.resource());
	if (!event.has_transfer_segment())
		return (event.has_execution() || event.has_activity()) && has_resource(event, request.resource());
	const auto& t = event.transfer_segment();
	return (t.stage() == v1::TransferSegment::LOCAL_POST && key(t.src()) == resource) ||
	       (t.stage() == v1::TransferSegment::REMOTE_VISIBLE && key(t.dst()) == resource);
}

}  // namespace

causality::TopologyCandidates Store::candidates(std::string_view tenant, const v1::ImpactRequest& request) {
	if (tenant.empty() || !causality::stable(request.resource()) || request.job_ids().empty() ||
	    request.job_ids_size() > 8 || request.begin_ns() <= 0 || request.begin_ns() >= request.end_ns() ||
	    request.input_cutoff_ns() < request.end_ns() ||
	    request.end_ns() - request.begin_ns() > causality::kMaxWindowNs)
		throw Error("invalid resource index bounds");
	constexpr size_t kRows = 4096;
	constexpr size_t kBytes = 8 << 20;
	detail::Where where;
	const auto owner = where.param("String", std::string(tenant));
	const auto ref = where.param("String", sha256_hex(request.resource().SerializeAsString()).substr(0, 24));
	std::string jobs;
	std::set<std::string> allowed, matched, snapshots, boundaries;
	for (const auto& job : request.job_ids()) {
		if (job.empty() || job.size() > 256 || !allowed.insert(job).second)
			throw Error("invalid resource index scope");
		if (!jobs.empty())
			jobs += ",";
		jobs += where.param("String", job);
	}
	auto scope =
	        std::format("tenant={} AND job IN ({}) AND received_ns<={}", owner, jobs, request.input_cutoff_ns());
	auto check = std::format(
	        "SELECT DISTINCT toUInt8(cityHash64(job,source,sequence)%16) FROM {} WHERE {} "
	        "AND normalized=1 AND has(splitByChar(',',links),{}) AND event_time<{} AND (event_time>={} OR "
	        "event_end>{}) "
	        "AND (job,source,sequence,received_ns,event_time,event_end) GLOBAL NOT IN (SELECT "
	        "job,source,sequence,received_ns,valid_from_ns,valid_until_ns "
	        "FROM {} WHERE {} AND resource_ref={} AND salt<16 AND bucket<=intDiv({},60000000000) AND "
	        "valid_from_ns<{} AND (valid_from_ns>={} OR valid_until_ns>{})) "
	        "ORDER BY 1 LIMIT "
	        "16{},skip_unavailable_shards=0,max_bytes_to_read=67108864,max_rows_in_set=65536,set_overflow_mode='"
	        "throw'",
	        qualified("causality_events_v1"), scope, ref, request.end_ns(), request.begin_ns(), request.begin_ns(),
	        qualified("causality_resource_index_v2"), scope, ref, request.end_ns(), request.end_ns(),
	        request.begin_ns(), request.begin_ns(), query_settings());
	std::vector<uint8_t> missing;
	const auto strict = query_settings() + ",skip_unavailable_shards=0,max_bytes_to_read=67108864";
	auto progress_sql = std::format(
	        "SELECT DISTINCT salt FROM (SELECT job,salt,bucket,max(expected) AS needed,max(observed) AS reached "
	        "FROM ("
	        "SELECT job,salt,bucket,received_ns AS expected,toInt64(0) AS observed FROM {} "
	        "WHERE {} AND resource_ref={} AND valid_from_ns<{} AND valid_until_ns>={} UNION ALL "
	        "SELECT job,salt,bucket,toInt64(0) AS expected,through_ns AS observed FROM {} "
	        "WHERE tenant={} AND job IN ({}) AND resource_ref={} AND bucket<=intDiv({},60000000000)"
	        ") GROUP BY job,salt,bucket HAVING needed>reached) ORDER BY salt LIMIT 16{}",
	        qualified("causality_resource_index_v2"), scope, ref, request.end_ns(), request.begin_ns(),
	        qualified("causality_index_progress_v1"), owner, jobs, ref, request.end_ns(), strict);
	ch::Query progress(progress_sql);
	progress.SetParams(where.params);
	progress.OnData([&](const ch::Block& b) {
		for (size_t i = 0; i < b.GetRowCount(); ++i) {
			boundaries.insert("resource_index_behind");
			missing.push_back(detail::number_at<uint8_t>(b[0], i));
		}
	});
	ch::Query audit(check);
	audit.SetParams(where.params);
	audit.OnData([&](const ch::Block& b) {
		for (size_t i = 0; i < b.GetRowCount(); ++i)
			missing.push_back(detail::number_at<uint8_t>(b[0], i));
	});
	auto sql = std::format(
	        "SELECT data FROM {} WHERE {} AND event_time<{} AND (event_time>={} OR event_end>{}) "
	        "AND (job,source,sequence) GLOBAL IN (SELECT job,source,sequence FROM {} WHERE {} "
	        "AND resource_ref={} AND valid_from_ns<{} AND (valid_from_ns>={} OR valid_until_ns>{}) "
	        "GROUP BY job,source,sequence ORDER BY job,source,sequence LIMIT {}) "
	        "ORDER BY job,source,sequence,data LIMIT "
	        "{}{},skip_unavailable_shards=0,max_block_size=128,max_bytes_to_read=67108864",
	        qualified("causality_events_v1"), scope, request.end_ns(), request.begin_ns(), request.begin_ns(),
	        qualified("causality_resource_index_v2"), scope, ref, request.end_ns(), request.begin_ns(),
	        request.begin_ns(), kRows + 1, kRows + 1, query_settings());
	ch::Query query(sql);
	query.SetParams(where.params);
	size_t rows = 0, bytes = 0;
	query.OnData([&](const ch::Block& block) {
		for (size_t i = 0; i < block.GetRowCount(); ++i) {
			auto data = detail::string_at(block[0], i);
			if (++rows > kRows || data.size() > kBytes - bytes) {
				boundaries.insert("resource_index_budget");
				break;
			}
			bytes += data.size();
			v1::Event e;
			if (!e.ParseFromString(data) || !causality::valid(e) || !allowed.contains(e.job_id())) {
				boundaries.insert("resource_index_conflict");
				continue;
			}
			if (!matches(e, request))
				continue;
			matched.insert(e.job_id());
			if (e.has_topology_binding()) {
				const auto& b = e.topology_binding();
				if (!b.complete() || b.mapping_quality() != "authoritative")
					boundaries.insert("incomplete_topology");
				snapshots.insert(b.snapshot_id());
			}
		}
	});
	auto conn = acquire();
	try {
		if (!opts_.cluster.empty()) {
			const auto cluster = detail::sql_string(opts_.cluster);
			const auto confirm = std::format(
			        "SELECT toUInt64(uniqExact(_shard_num)), "
			        "(SELECT toUInt64(uniqExact(shard_num)) FROM system.clusters WHERE cluster={0}) "
			        "FROM cluster({0},system.one){1}",
			        cluster, strict);
			bool complete = false;
			ch::Query receipt(confirm);
			receipt.OnData([&](const ch::Block& b) {
				if (b.GetRowCount() != 1)
					return;
				auto expected = detail::number_at<uint64_t>(b[1], 0);
				complete = expected && detail::number_at<uint64_t>(b[0], 0) == expected;
			});
			conn->Select(receipt);
			if (!complete)
				return {{}, {}, {"resource_index_missing_physical_shards"}};
		}
		conn->Select(audit);
		conn->Select(progress);
		conn->Select(query);
	} catch (const ch::ServerException& e) {
		switch (e.GetCode()) {
			case ch::UNKNOWN_TABLE:
				return {{}, {}, {"resource_index_unavailable"}};
			case ch::SET_SIZE_LIMIT_EXCEEDED:
			case ch::TOO_MANY_ROWS:
			case ch::TOO_MANY_ROWS_OR_BYTES:
				return {{}, {}, {"resource_index_budget"}};
			default:
				throw;
		}
	}
	conn.done();
	std::ranges::sort(missing);
	missing.erase(std::unique(missing.begin(), missing.end()), missing.end());
	if (!missing.empty())
		boundaries.insert("resource_index_missing_shards");
	if (matched.size() != allowed.size())
		boundaries.insert("resource_index_incomplete");
	return {{matched.begin(), matched.end()},
	        {snapshots.begin(), snapshots.end()},
	        {boundaries.begin(), boundaries.end()},
	        missing.empty() ? request.input_cutoff_ns() : 0,
	        std::move(missing)};
}
}  // namespace etrace::storage::clickhouse
