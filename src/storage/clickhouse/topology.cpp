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
	const std::string shard = opts_.cluster.empty() ? "toUInt32(1)" : "toUInt32(_shard_num)";
	auto check = std::format(
	        "SELECT DISTINCT toUInt8(cityHash64(job,source,sequence)%16) FROM {} WHERE {} "
	        "AND normalized=1 AND has(splitByChar(',',links),{}) AND event_time<{} AND (event_time>={} OR "
	        "event_end>{}) "
	        "AND ({},job,source,sequence,received_ns,event_time,event_end) GLOBAL NOT IN (SELECT {},"
	        "job,source,sequence,received_ns,valid_from_ns,valid_until_ns "
	        "FROM {} WHERE {} AND resource_ref={} AND salt<16 AND bucket<=intDiv({},60000000000) AND "
	        "valid_from_ns<{} AND (valid_from_ns>={} OR valid_until_ns>{})) "
	        "ORDER BY 1 LIMIT "
	        "16{},skip_unavailable_shards=0,max_bytes_to_read=67108864,max_rows_in_set=65536,set_overflow_mode='"
	        "throw'",
	        qualified("causality_events_v1"), scope, ref, request.end_ns(), request.begin_ns(), request.begin_ns(),
	        shard, shard, qualified("causality_resource_index_v2"), scope, ref, request.end_ns(), request.end_ns(),
	        request.begin_ns(), request.begin_ns(), query_settings());
	std::vector<uint8_t> missing;
	const auto strict = query_settings() + ",skip_unavailable_shards=0,max_bytes_to_read=67108864";
	// The materialized views run locally. A high watermark from a different shard cannot close a gap.
	const auto receipts =
	        opts_.cluster.empty() ? "system.one" : "cluster(" + detail::sql_string(opts_.cluster) + ",system.one)";
	const auto expected = opts_.cluster.empty()
	                              ? "toUInt64(1)"
	                              : "(SELECT toUInt64(uniqExact(shard_num)) FROM system.clusters WHERE cluster=" +
	                                        detail::sql_string(opts_.cluster) + ")";
	auto progress_sql = std::format(
	        "SELECT physical, max(ack), groupUniqArrayIf(16)(salt,needed>reached), "
	        "{0} FROM (SELECT physical,job,salt,bucket,max(required_ns) AS needed,max(observed) AS reached,"
	        "max(receipt) AS ack FROM ("
	        "SELECT {1} AS physical,job,toUInt8(cityHash64(job,source,sequence)%16) AS salt,"
	        "intDiv(event_time,60000000000) AS bucket,received_ns AS required_ns,toInt64(0) AS observed,"
	        "toUInt8(0) AS receipt FROM {2} WHERE {3} AND normalized=1 AND has(splitByChar(',',links),{4}) "
	        "AND event_time<{5} AND (event_time>={6} OR event_end>{6}) UNION ALL "
	        "SELECT {1},job,salt,bucket,toInt64(0),through_ns,toUInt8(0) FROM {7} "
	        "WHERE tenant={8} AND job IN ({9}) AND resource_ref={4} AND bucket<=intDiv({5},60000000000) UNION ALL "
	        "SELECT {1},'',toUInt8(0),toInt64(0),toInt64(0),toInt64(0),toUInt8(1) FROM {10}"
	        ") GROUP BY physical,job,salt,bucket) GROUP BY physical LIMIT 1025{11}",
	        expected, shard, qualified("causality_events_v1"), scope, ref, request.end_ns(), request.begin_ns(),
	        qualified("causality_index_progress_v1"), owner, jobs, receipts, strict);
	ch::Query progress(progress_sql);
	progress.SetParams(where.params);
	std::set<uint32_t> replies;
	uint64_t expected_rows = 0;
	progress.OnData([&](const ch::Block& b) {
		for (size_t i = 0; i < b.GetRowCount(); ++i) {
			const auto physical = detail::number_at<uint32_t>(b[0], i);
			const auto expected_count = detail::number_at<uint64_t>(b[3], i);
			if (!physical || !detail::number_at<uint8_t>(b[1], i) || !replies.insert(physical).second ||
			    (expected_rows && expected_count != expected_rows))
				throw Error("conflicting resource index response");
			expected_rows = expected_count;
			const auto salts = b[2]->As<ch::ColumnArray>()->GetAsColumn(i);
			for (size_t j = 0; j < salts->Size(); ++j) {
				boundaries.insert("resource_index_behind");
				missing.push_back(detail::number_at<uint8_t>(salts, j));
			}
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
	        "AND ({},job,source,sequence) GLOBAL IN (SELECT {} AS physical,job,source,sequence FROM {} WHERE {} "
	        "AND resource_ref={} AND valid_from_ns<{} AND (valid_from_ns>={} OR valid_until_ns>{}) "
	        "GROUP BY physical,job,source,sequence ORDER BY job,source,sequence,physical LIMIT {}) "
	        "ORDER BY job,source,sequence,data LIMIT "
	        "{}{},skip_unavailable_shards=0,max_block_size=128,max_bytes_to_read=67108864",
	        qualified("causality_events_v1"), scope, request.end_ns(), request.begin_ns(), request.begin_ns(),
	        shard, shard, qualified("causality_resource_index_v2"), scope, ref, request.end_ns(),
	        request.begin_ns(), request.begin_ns(), kRows + 1, kRows + 1, query_settings());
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
		conn->Select(audit);
		conn->Select(progress);
		if (!expected_rows || expected_rows > 1024 || expected_rows != replies.size())
			return {{}, {}, {"resource_index_missing_physical_shards"}};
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
