#include "storage/clickhouse/routing.h"

#include <algorithm>
#include <format>
#include <set>
#include "platform/time.h"
#include "storage/clickhouse/detail.h"

namespace etrace::storage::clickhouse {
namespace {
constexpr auto fields =
        "tenant,job,host,source,sequence,event_time,event_end,normalized,capability,received_ns,stored_at,data,"
        "contract_revision,links,trace_key,context_kind,gap_start,gap_end,provider,payload_kind";
constexpr auto route_fields = "cluster_uid,route_epoch,virtual_bucket,ingest_batch_ref";
constexpr auto buckets_table = "causality_events_v2";
constexpr auto restore_table = "causality_events_restore_v1";
constexpr auto ledger = "causality_route_progress_v1";
bool identifier(const std::string& value) {
	return !value.empty() && value.size() <= 128 &&
	       value.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-") ==
	               std::string::npos;
}
}  // namespace

void decode_fields(config::Fields& f, LiveRoute& r) {
	f("tenant", r.tenant)("job", r.job)("cluster_uid", r.cluster_uid)("epoch", r.epoch)("buckets", r.buckets)(
	        "begin_ns", r.begin_ns)("end_ns", r.end_ns)("events_v2_read", r.events_v2_read)("events_v2_write",
	                                                                                        r.events_v2_write);
}
void validate_routes(const Options& options) {
	if (options.live_routes.size() > 16)
		throw Error("too many live fact routes");
	std::set<std::pair<std::string, std::string>> unique;
	for (const auto& r : options.live_routes) {
		if (!options.causality_enabled || !options.retain_batch_ref || options.update_causal_ttl ||
		    !r.events_v2_read || !identifier(r.tenant) || !identifier(r.job) || !identifier(r.cluster_uid) ||
		    !r.epoch || (r.buckets != 4 && r.buckets != 16 && r.buckets != 64) ||
		    !unique.emplace(r.tenant, r.job).second || r.begin_ns <= 0 || r.end_ns <= r.begin_ns ||
		    r.end_ns > unix_nano(now()) || r.end_ns - r.begin_ns < 86400000000000LL * options.fact_ttl_days)
			throw Error("invalid live fact route or insufficient migration interval");
	}
}
namespace {
std::string job_scope(const LiveRoute& r) {
	return std::format("tenant={} AND job={}", detail::sql_string(r.tenant), detail::sql_string(r.job));
}
std::string route_scope(const LiveRoute& r) {
	return std::format("{} AND cluster_uid={} AND route_epoch={}", job_scope(r), detail::sql_string(r.cluster_uid),
	                   r.epoch);
}
}  // namespace
void Store::verify_routes() {
	const auto settings = query_settings() +
	                      ",skip_unavailable_shards=0,max_rows_to_read=32000000,max_bytes_to_read=6442450944,read_"
	                      "overflow_mode='throw'";
	for (const auto& r : opts_.live_routes) {
		const auto scope = route_scope(r);
		execute(
		        std::format("SELECT throwIf(count()=0 OR min(begin_ns)>{0} OR max(end_ns)<{1} OR "
		                    "countIf(buckets!={2} OR (begin_ns>{0} AND prior_end<begin_ns))!=0,'unverified "
		                    "migration range') "
		                    "FROM (SELECT begin_ns,end_ns,buckets,max(end_ns) OVER (ORDER BY begin_ns,end_ns "
		                    "ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS prior_end "
		                    "FROM {3} WHERE {4} AND end_ns>{0} AND begin_ns<{1} AND end_ns>begin_ns AND "
		                    "end_ns-begin_ns<=60000000000 {5}){6}",
		                    r.begin_ns, r.end_ns, r.buckets, qualified(ledger), scope,
		                    r.events_v2_write ? "AND reverse_verified=1" : "", settings));
		const auto range = std::format(" AND received_ns>={} AND received_ns<{}", r.begin_ns, r.end_ns);
		const auto source = std::format(
		        "SELECT {},ingest_batch_ref,toUInt8(cityHash64(tenant,job,source)%{}) AS virtual_bucket FROM "
		        "{} WHERE {}{}",
		        fields, r.buckets, qualified("causality_events_v1"), job_scope(r), range);
		const auto shadow = std::format("SELECT {},ingest_batch_ref,virtual_bucket FROM {} WHERE {}{}", fields,
		                                qualified(buckets_table), scope, range);
		for (const auto& delta : {source + " EXCEPT DISTINCT " + shadow, shadow + " EXCEPT DISTINCT " + source})
			execute("SELECT throwIf(count()!=0,'live route mismatch') FROM (" + delta + ")" + settings);
		if (r.events_v2_write) {
			const auto reverse = std::format("SELECT {},ingest_batch_ref,virtual_bucket FROM {} WHERE {}{}",
			                                 fields, qualified(restore_table), scope, range);
			for (const auto& delta :
			     {shadow + " EXCEPT DISTINCT " + reverse, reverse + " EXCEPT DISTINCT " + shadow})
				execute("SELECT throwIf(count()!=0,'unverified reverse route') FROM (" + delta + ")" +
				        settings);
		}
	}
}
std::string Store::fact_table(std::string_view tenant, std::string_view job) const {
	const auto original = qualified("causality_events_v1");
	std::string moved, active;
	for (const auto& r : opts_.live_routes) {
		if (r.tenant != tenant || (!job.empty() && job != r.job))
			continue;
		const auto range = std::format(" AND received_ns>={} AND received_ns<{}", r.begin_ns, r.end_ns);
		if (!moved.empty()) {
			moved += " OR ";
			active += " OR ";
		}
		moved += "(" + job_scope(r) + range + ")";
		active += "(" + route_scope(r) +
		          (r.events_v2_write ? " AND received_ns>=" + std::to_string(r.begin_ns) : range) + ")";
	}
	if (active.empty())
		return original;
	return std::format(
	        "(SELECT {0},ingest_batch_ref FROM {1} WHERE NOT ({2}) UNION DISTINCT SELECT {0},ingest_batch_ref FROM "
	        "{3} WHERE {4})",
	        fields, original, moved, qualified(buckets_table), active);
}

void Store::mirror_batch(const LiveRoute& r, const std::string& token) {
	const auto columns = std::string(fields) + ",ingest_batch_ref";
	const auto filter = " AND ingest_batch_ref=" + detail::sql_string(token);
	const auto original = qualified("causality_events_v1");
	const auto primary = "SELECT DISTINCT " + columns + " FROM " + qualified(buckets_table) + " WHERE " +
	                     route_scope(r) + filter;
	const auto mirror = "SELECT DISTINCT " + columns + " FROM " + original + " WHERE " + job_scope(r) + filter;
	const auto settings = query_settings() +
	                      ",skip_unavailable_shards=0,insert_distributed_sync=1,max_bytes_to_read=536870912,read_"
	                      "overflow_mode='throw'";
	const auto missing = primary + " EXCEPT DISTINCT " + mirror;
	execute("INSERT INTO " + original + " (" + columns + ") SELECT * FROM (" + missing + ")" + settings);
	for (const auto& delta : {missing, mirror + " EXCEPT DISTINCT " + primary})
		execute("SELECT throwIf(count()!=0,'reverse batch mismatch') FROM (" + delta + ")" + settings);
}

void decode_fields(config::Fields& f, RouteSlice& s) {
	f("tenant", s.tenant)("job", s.job)("cluster_uid", s.cluster_uid)("epoch", s.epoch)("buckets", s.buckets)(
	        "begin_ns", s.begin_ns)("end_ns", s.end_ns)("verify_reverse", s.verify_reverse);
}
void RouteSlice::validate() const {
	if (!identifier(tenant) || !identifier(job) || !identifier(cluster_uid) || !epoch ||
	    (buckets != 4 && buckets != 16 && buckets != 64) || begin_ns <= 0 || end_ns <= begin_ns ||
	    end_ns - begin_ns > 60000000000LL || end_ns > unix_nano(now()))
		throw Error("invalid fact migration slice");
}

std::vector<std::string> route_schema(const Options& o) {
	if (!o.causality_enabled)
		throw Error("fact routing requires causality storage");
	std::vector<std::string> sql;
	const auto db = quote_ident(o.database);
	const auto cluster = o.cluster.empty() ? std::string{} : " ON CLUSTER " + quote_ident(o.cluster);
	const auto engine = o.cluster.empty() ? "MergeTree" : "ReplicatedMergeTree";
	for (const std::string name : {buckets_table, restore_table, ledger}) {
		const auto local = db + "." + quote_ident(o.local_name(name));
		const auto progress = name == ledger;
		const auto columns =
		        progress ? "(tenant String,job String,cluster_uid String,route_epoch UInt64,buckets "
		                   "UInt8,begin_ns Int64,end_ns Int64,reverse_verified UInt8,stored_at DateTime "
		                   "DEFAULT now())"
		                 : "(tenant String,job String,host String,source String,sequence UInt64,event_time "
		                   "Int64,event_end Int64,normalized UInt8,capability UInt8,received_ns "
		                   "Int64,stored_at DateTime,data String,contract_revision UInt32,links "
		                   "String,trace_key String,context_kind UInt8,gap_start Int64,gap_end Int64,provider "
		                   "LowCardinality(String),payload_kind LowCardinality(String),cluster_uid "
		                   "String,route_epoch UInt64,virtual_bucket UInt8,ingest_batch_ref String)";
		const auto order =
		        progress ? "tenant,job,cluster_uid,route_epoch,begin_ns,end_ns"
		        : name == buckets_table
		                ? "tenant,job,cluster_uid,route_epoch,virtual_bucket,source,event_time,sequence"
		                : "tenant,job,event_time,source,sequence";
		sql.push_back(std::format(
		        "CREATE TABLE IF NOT EXISTS {}{} {} ENGINE={} PARTITION BY toDate(stored_at) ORDER "
		        "BY ({}) TTL stored_at + INTERVAL {} DAY",
		        local, cluster, columns, engine, order, progress ? o.fact_ttl_days + 1 : o.fact_ttl_days));
		if (o.cluster.empty() && name == buckets_table)
			sql.back() += " SETTINGS non_replicated_deduplication_window=10000";
		if (!o.cluster.empty()) {
			const auto route = name == buckets_table ? "tenant,job,cluster_uid,route_epoch,virtual_bucket"
			                                         : "tenant,job";
			sql.push_back(std::format(
			        "CREATE TABLE IF NOT EXISTS {}.{}{} AS {} ENGINE=Distributed({},{},{},cityHash64({}))",
			        db, quote_ident(name), cluster, local, quote_ident(o.cluster), db,
			        quote_ident(o.local_name(name)), route));
		}
	}
	return sql;
}

void copy_route(std::stop_token stop, Store& store, const Options& o, const RouteSlice& slice) {
	slice.validate();
	if (!o.causality_enabled || slice.begin_ns <= unix_nano(now() - std::chrono::days(o.fact_ttl_days) + 1min))
		throw Error("migration source retention insufficient");
	const auto db = quote_ident(o.database) + ".";
	const auto cluster = detail::sql_string(slice.cluster_uid);
	const auto job = detail::sql_string(slice.job), tenant = detail::sql_string(slice.tenant);
	const auto scope = std::format("tenant={} AND job={}", tenant, job);
	const auto range =
	        std::format("{} AND received_ns>={} AND received_ns<{}", scope, slice.begin_ns, slice.end_ns);
	const auto route = std::format("cluster_uid={} AND route_epoch={}", cluster, slice.epoch);
	const auto routed = range + " AND " + route;
	auto seconds = std::max<int64_t>(1, std::chrono::ceil<std::chrono::seconds>(o.max_execution_time).count());
	const auto settings = std::format(
	        " SETTINGS "
	        "max_execution_time={},max_memory_usage={},max_rows_to_group_by={},max_rows_to_read=4000000,max_bytes_"
	        "to_read=536870912,read_overflow_mode='throw',group_by_overflow_mode='throw',skip_unavailable_shards=0,"
	        "insert_distributed_sync=1",
	        seconds, o.max_memory_usage, o.max_rows_to_group_by);
	auto run = [&](const std::string& sql) {
		if (stop.stop_requested())
			throw Error("migration cancelled");
		store.execute(sql + settings);
	};
	auto check_route = [&] {
		run(std::format(
		        "SELECT throwIf(count()!=0,'route epoch conflict') FROM {}{} WHERE {} AND {} AND buckets!={}",
		        db, ledger, scope, route, slice.buckets));
	};
	check_route();
	const auto columns = std::format("{},{}", fields, route_fields);
	const auto source = std::format(
	        "SELECT DISTINCT {},{} AS cluster_uid,toUInt64({}) AS "
	        "route_epoch,toUInt8(cityHash64(tenant,job,source)%{}) AS virtual_bucket,ingest_batch_ref FROM "
	        "{}causality_events_v1 WHERE {}",
	        fields, cluster, slice.epoch, slice.buckets, db, range);
	const auto shadow = std::format("SELECT DISTINCT {} FROM {}{} WHERE {}", columns, db, buckets_table, routed);
	const auto reverse = std::format("SELECT DISTINCT {} FROM {}{} WHERE {}", columns, db, restore_table, routed);
	auto reconcile = [&](std::string_view table, const std::string& from, const std::string& to) {
		const auto missing = from + " EXCEPT DISTINCT " + to;
		run(std::format("INSERT INTO {}{} ({}) SELECT * FROM ({})", db, table, columns, missing));
		for (const auto& delta : {missing, to + " EXCEPT DISTINCT " + from})
			run("SELECT throwIf(count()!=0,'fact route mismatch') FROM (" + delta + ")");
	};
	reconcile(buckets_table, source, shadow);
	if (slice.verify_reverse)
		reconcile(restore_table, shadow, reverse);
	check_route();
	run(std::format(
	        "INSERT INTO {}{} (tenant,job,cluster_uid,route_epoch,buckets,begin_ns,end_ns,reverse_verified) SELECT "
	        "{},{},{},{},{},{},{},{}",
	        db, ledger, tenant, job, cluster, slice.epoch, slice.buckets, slice.begin_ns, slice.end_ns,
	        slice.verify_reverse ? 1 : 0));
}
}  // namespace etrace::storage::clickhouse
