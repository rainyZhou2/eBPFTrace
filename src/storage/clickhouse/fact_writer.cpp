#include <algorithm>
#include <map>
#include <set>
#include "core/causality/facts.h"
#include "platform/digest.h"
#include "platform/hex.h"
#include "storage/clickhouse/detail.h"
#include "storage/clickhouse/link_index.h"

namespace etrace::storage::clickhouse {
using namespace detail;
namespace {
ch::Block fact_columns(std::string_view tenant, const causality::v1::FactBatch& batch) {
	auto tenants = std::make_shared<ch::ColumnString>();
	auto jobs = std::make_shared<ch::ColumnString>();
	auto hosts = std::make_shared<ch::ColumnString>();
	auto sources = std::make_shared<ch::ColumnString>();
	auto sequences = std::make_shared<ch::ColumnUInt64>();
	auto times = std::make_shared<ch::ColumnInt64>();
	auto ends = std::make_shared<ch::ColumnInt64>();
	auto normalized = std::make_shared<ch::ColumnUInt8>();
	auto capability = std::make_shared<ch::ColumnUInt8>();
	auto links = std::make_shared<ch::ColumnString>();
	auto traces = std::make_shared<ch::ColumnString>();
	auto kinds = std::make_shared<ch::ColumnUInt8>();
	auto gap_start = std::make_shared<ch::ColumnInt64>();
	auto gap_end = std::make_shared<ch::ColumnInt64>();
	auto providers = std::make_shared<ch::ColumnString>();
	auto contracts = std::make_shared<ch::ColumnUInt32>();
	auto payload_kinds = std::make_shared<ch::ColumnString>();
	auto data = std::make_shared<ch::ColumnString>();
	for (const auto& event : batch.events()) {
		tenants->Append(std::string(tenant));
		jobs->Append(event.job_id());
		hosts->Append(event.host_id());
		sources->Append(event.id().source_instance());
		sequences->Append(event.id().sequence());
		if (event.has_topology_binding()) {
			times->Append(event.topology_binding().valid_from_ns());
			ends->Append(event.topology_binding().valid_until_ns());
		} else {
			times->Append(event.stamp().normalized_ns());
			const auto* finish = causality::end(event);
			ends->Append(finish && finish->has_normalized_ns() ? finish->normalized_ns()
			                                                   : event.stamp().normalized_ns());
		}
		normalized->Append(event.stamp().has_normalized_ns());
		capability->Append(event.has_capabilities());
		links->Append(index_keys(event));
		traces->Append(hex_encode(
		        std::span(reinterpret_cast<const uint8_t*>(event.trace_id().data()), event.trace_id().size())));
		gap_start->Append(event.gap().first_time_ns());
		gap_end->Append(event.gap().last_time_ns());
		kinds->Append(event.has_lifecycle() ? 1 : event.has_gap() ? 2 : 0);
		providers->Append(event.provider());
		const auto* field = event.payload_case() != causality::v1::Event::PAYLOAD_NOT_SET
		                            ? event.GetDescriptor()->FindFieldByNumber(event.payload_case())
		                            : nullptr;
		contracts->Append(event.contract_revision());
		payload_kinds->Append(field ? std::string(field->name()) : std::string{});
		data->Append(event.SerializeAsString());
	}
	ch::Block block;
	block.AppendColumn("tenant", tenants);
	block.AppendColumn("job", jobs);
	block.AppendColumn("host", hosts);
	block.AppendColumn("source", sources);
	block.AppendColumn("sequence", sequences);
	block.AppendColumn("event_time", times);
	block.AppendColumn("event_end", ends);
	block.AppendColumn("normalized", normalized);
	block.AppendColumn("capability", capability);
	block.AppendColumn("links", links);
	block.AppendColumn("trace_key", traces);
	block.AppendColumn("context_kind", kinds);
	block.AppendColumn("gap_start", gap_start);
	block.AppendColumn("gap_end", gap_end);
	block.AppendColumn("provider", providers);
	block.AppendColumn("payload_kind", payload_kinds);
	block.AppendColumn("contract_revision", contracts);
	block.AppendColumn("data", data);
	return block;
}
void append_route(ch::Block& block, const LiveRoute& route, const causality::v1::FactBatch& batch, int64_t timestamp,
                  const std::map<std::string, uint8_t>& mapping) {
	auto cluster = std::make_shared<ch::ColumnString>();
	auto epoch = std::make_shared<ch::ColumnUInt64>();
	auto bucket = std::make_shared<ch::ColumnUInt8>();
	auto received = std::make_shared<ch::ColumnInt64>();
	auto stored = std::make_shared<ch::ColumnDateTime>();
	for (const auto& e : batch.events()) {
		cluster->Append(route.cluster_uid);
		epoch->Append(route.epoch);
		bucket->Append(mapping.at(e.id().source_instance()));
		received->Append(timestamp);
		stored->Append(timestamp / 1000000000);
	}
	block.AppendColumn("cluster_uid", cluster);
	block.AppendColumn("route_epoch", epoch);
	block.AppendColumn("virtual_bucket", bucket);
	block.AppendColumn("received_ns", received);
	block.AppendColumn("stored_at", stored);
}
std::string batch_digest(const causality::v1::FactBatch& batch) {
	std::set<std::string> expected;
	for (const auto& e : batch.events())
		expected.insert(sha256_hex(e.SerializeAsString()));
	std::string digest;
	for (auto& hash : expected)
		digest += hash;
	return sha256_hex(digest);
}
}  // namespace
void Store::write_facts(std::string_view tenant, const causality::v1::FactBatch& batch) {
	if (opts_.live_routes.empty())
		return write_block(tenant, batch, nullptr);
	std::map<size_t, causality::v1::FactBatch> groups;
	for (const auto& event : batch.events()) {
		const auto route = std::ranges::find_if(opts_.live_routes, [&](const LiveRoute& r) {
			return r.events_v2_write && r.tenant == tenant && r.job == event.job_id();
		});
		auto& group = groups[route - opts_.live_routes.begin()];
		*group.add_events() = event;
	}
	for (auto& [index, group] : groups) {
		group.set_batch_id(batch.batch_id());
		if (batch.has_trigger())
			*group.mutable_trigger() = batch.trigger();
		write_block(tenant, group, index == opts_.live_routes.size() ? nullptr : &opts_.live_routes[index]);
	}
}
void Store::write_block(std::string_view tenant, const causality::v1::FactBatch& batch, const LiveRoute* route) {
	auto table = qualified(route ? "causality_events_v2" : "causality_events_v1");
	auto block = fact_columns(tenant, batch);
	const auto token =
	        sha256_hex(std::to_string(tenant.size()) + ":" + std::string(tenant) + batch.SerializeAsString());
	if (opts_.retain_batch_ref) {
		auto refs = std::make_shared<ch::ColumnString>();
		for (size_t i = 0; i < block.GetRowCount(); ++i)
			refs->Append(token);
		block.AppendColumn("ingest_batch_ref", refs);
	}
	std::string additional;
	if (route) {
		if (batch.events_size() > 50000)
			throw Error("routed batch too large");
		Where where;
		std::map<std::string, uint8_t> mapping;
		std::string keys;
		for (const auto& e : batch.events()) {
			const auto& id = e.id().source_instance();
			if (!mapping.try_emplace(id).second)
				continue;
			if (!keys.empty())
				keys += ',';
			keys += where.param("String", id);
		}
		if (keys.empty() || mapping.size() > 4096)
			throw Error("invalid routed batch sources");
		const auto scope = std::format(
		        "tenant={} AND job={} AND cluster_uid={} AND route_epoch={} AND ingest_batch_ref={}",
		        sql_string(route->tenant), sql_string(route->job), sql_string(route->cluster_uid), route->epoch,
		        sql_string(token));
		const auto settings =
		        query_settings() +
		        ",skip_unavailable_shards=0,max_bytes_to_read=536870912,read_overflow_mode='throw'";
		ch::Query q(std::format(
		        "WITH ifNull((SELECT min(received_ns) FROM {} WHERE {}),toInt64(0)) AS prior SELECT "
		        "src,toUInt8(cityHash64({},{},src)%{}),"
		        "if(prior>0,prior,toUnixTimestamp64Nano(now64(9))) FROM (SELECT arrayJoin([{}]) AS src){}",
		        table, scope, sql_string(route->tenant), sql_string(route->job), route->buckets, keys,
		        settings));
		q.SetParams(where.params);
		int64_t timestamp = 0;
		size_t rows = 0;
		q.OnData([&](const ch::Block& b) {
			for (size_t i = 0; i < b.GetRowCount(); ++i) {
				mapping.at(string_at(b[0], i)) = number_at<uint8_t>(b[1], i);
				timestamp = number_at<int64_t>(b[2], i);
				++rows;
			}
		});
		auto connection = acquire();
		connection->Select(q);
		connection.done();
		if (rows != mapping.size() || timestamp <= 0)
			throw Error("incomplete fact bucket assignment");
		append_route(block, *route, batch, timestamp, mapping);
		additional = ", cluster_uid, route_epoch, virtual_bucket, received_ns, stored_at";
	}
	{
		auto c = acquire();
		std::string sql =
		        "INSERT INTO " + table +
		        " (tenant, job, host, source, sequence, event_time, event_end, normalized, capability, links, "
		        "trace_key, context_kind, gap_start, gap_end, provider, payload_kind, contract_revision, data" +
		        (opts_.retain_batch_ref ? ", ingest_batch_ref" : "") + additional +
		        ") SETTINGS insert_deduplicate = 1, insert_deduplication_token = " + sql_string(token);
		if (!opts_.cluster.empty()) {
			sql += ", insert_distributed_sync = 1";
		}
		c->BeginInsert(sql + " VALUES");
		c->SendInsertBlock(block);
		c->EndInsert();
		c.done();
	}
	if (route) {
		execute(std::format(
		        "SELECT "
		        "throwIf(lower(hex(SHA256(arrayStringConcat(arraySort(groupUniqArray(lower(hex(SHA256(data)))))"
		        "))))!={},'incomplete primary batch') "
		        "FROM {} WHERE tenant={} AND job={} AND cluster_uid={} AND route_epoch={} AND "
		        "ingest_batch_ref={} {},skip_unavailable_shards=0,max_bytes_to_read=536870912",
		        sql_string(batch_digest(batch)), table, sql_string(route->tenant), sql_string(route->job),
		        sql_string(route->cluster_uid), route->epoch, sql_string(token), query_settings()));
		mirror_batch(*route, token);
	}
}

}  // namespace etrace::storage::clickhouse
