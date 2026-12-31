#include <format>
#include <regex>
#include <string>
#include <vector>

#include "storage/clickhouse/routing.h"

namespace etrace::storage::clickhouse {

namespace {

constexpr const char* kChainColumns = R"(	chain_comm Array(LowCardinality(String)),
	chain_pid Array(UInt32),
	chain_wake_stack Array(Array(String)),
	chain_wait_stack Array(Array(String)),
	chain_wait_ns Array(UInt64),
	chain_trace_id Array(String),
	chain_span_id Array(String),
	chain_wake_evidence Array(UInt8),
	chain_wait_evidence Array(UInt8),)";

struct TableDef {
	std::string name;
	std::string columns;
	std::string order;
	std::string extra;
};

std::vector<TableDef> tables(const Options& o) {
	std::string chain = kChainColumns;
	return {
	        {o.samples_table, std::string(R"(	batch_id String,
	window_start DateTime64(9, 'UTC'),
	window_end DateTime64(9, 'UTC'),
	node LowCardinality(String),
	agent_id String,
	labels Map(LowCardinality(String), String),
	pid UInt32,
	tid UInt32,
	comm LowCardinality(String),
	container_id String,
	reason LowCardinality(String),
	stack Array(String),
)") + chain + R"(
	blocked_ns UInt64,
	count UInt64)",
	         "PARTITION BY toDate(window_start) ORDER BY (node, comm, window_start)",
	         std::format("TTL toDateTime(window_start) + INTERVAL {} DAY", o.ttl_days)},
	        {o.events_table, std::string(R"(	batch_id String,
	node LowCardinality(String),
	agent_id String,
	labels Map(LowCardinality(String), String),
	trace_id String,
	span_id String,
	start_time DateTime64(9, 'UTC'),
	end_time DateTime64(9, 'UTC'),
	duration_ns UInt64,
	pid UInt32,
	tid UInt32,
	comm LowCardinality(String),
	container_id String,
	reason LowCardinality(String),
	stack Array(String),
)") + chain.substr(0, chain.size() - 1) + R"(,
	INDEX idx_trace trace_id TYPE bloom_filter(0.01) GRANULARITY 4)",
	         "PARTITION BY toDate(start_time) ORDER BY (node, start_time)",
	         std::format("TTL toDateTime(start_time) + INTERVAL {} DAY", o.ttl_days)},
	};
}

// The added columns were introduced after the first schema. They are added
// with ALTER so existing tables migrate in place; writers name every
// column, so their position at the end of the table does not matter.
constexpr const char* kAddColumns =
        "ADD COLUMN IF NOT EXISTS pod_uid String DEFAULT '', "
        "ADD COLUMN IF NOT EXISTS pod LowCardinality(String) DEFAULT '', "
        "ADD COLUMN IF NOT EXISTS namespace LowCardinality(String) DEFAULT '', "
        "ADD COLUMN IF NOT EXISTS container LowCardinality(String) DEFAULT '', "
        "ADD COLUMN IF NOT EXISTS chain_wake_evidence Array(UInt8) DEFAULT [], "
        "ADD COLUMN IF NOT EXISTS chain_wait_evidence Array(UInt8) DEFAULT []";
constexpr const char* kAddEventColumns =
        ", ADD COLUMN IF NOT EXISTS gpu_stream UInt64 DEFAULT 0, "
        "ADD COLUMN IF NOT EXISTS gpu_launches UInt32 DEFAULT 0, "
        "ADD COLUMN IF NOT EXISTS evidence_tenant String DEFAULT '', "
        "ADD COLUMN IF NOT EXISTS evidence_job String DEFAULT '', "
        "ADD COLUMN IF NOT EXISTS evidence_id String DEFAULT ''";

bool ident(const std::string& s) {
	static const std::regex re("^[A-Za-z_][A-Za-z0-9_]*$");
	return std::regex_match(s, re);
}

}  // namespace

std::string quote_ident(const std::string& s) {
	std::string out = "`";
	for (char c : s) {
		if (c == '`') {
			out += "``";
		} else {
			out += c;
		}
	}
	return out + "`";
}

void Store::verify_schema() {
	auto verify = [&](const std::string& table, std::string_view columns) {
		try {
			execute(std::format("SELECT {} FROM {} LIMIT 0", columns, qualified(table)));
		} catch (const std::exception&) {
			throw Error("cannot read required ClickHouse columns in " + table);
		}
	};
	verify(opts_.events_table, "node,start_time,evidence_tenant,evidence_job,evidence_id,pod_uid,chain_wake_stack");
	verify(opts_.samples_table, "batch_id,stack,chain_wait_stack");
	verify(opts_.spans_table, "trace_id,span_id");
	verify("causality_events_v1", "tenant,job,source,sequence,received_ns,trace_key,payload_kind,provider,data");
	verify("causality_diagnoses_v1",
	       "tenant,id,job,revision,cutoff,publication_version,publication,data,sequence_closed");
	verify("causality_artifacts_v1", "tenant,id,revision,cutoff,digest,data,reader_contract,reader_payloads");
	verify("causality_resource_index_v2", "tenant,resource_ref,job,bucket,salt");
	verify("causality_index_progress_v1", "tenant,job,through_ns");
	verify("causality_lifecycle_v1", "tenant,job,resource_kind");
	verify("causality_coverage_v1", "tenant,diagnosis_id,accepted_events");
	verify("causality_edges_v1", "tenant,diagnosis_id,revision");
}

void Options::validate() const {
	validate_routes(*this);
	if (worker_contract_revision > 1)
		throw Error("unsupported worker contract revision");
	if (worker_payloads.size() > 64)
		throw Error("too many worker payloads");
	for (const auto& name : worker_payloads) {
		const auto* field = causality::v1::Event::descriptor()->FindFieldByName(name);
		if (!field || !field->containing_oneof() || field->containing_oneof()->name() != "payload")
			throw Error("unknown worker payload");
	}
	if (worker_jobs.size() > 256)
		throw Error("too many worker job scopes");
	for (const auto& job : worker_jobs)
		if (job.empty() || job.size() > 128 ||
		    job.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-") !=
		            std::string::npos)
			throw Error("invalid worker job scope");
	if (!tls_ca_file.empty() && (tls_ca_file.front() != '/' || tls_ca_file.find('\0') != std::string::npos))
		throw Error("tls_ca_file must be an absolute path");
	if (addrs.empty()) {
		throw Error("addrs is required");
	}
	for (const auto& a : addrs) {
		if (a.empty()) {
			throw Error("addrs must not contain empty entries");
		}
	}
	for (const auto* id : {&database, &samples_table, &events_table, &spans_table}) {
		if (!ident(*id)) {
			throw Error(std::format("invalid identifier \"{}\"", *id));
		}
	}
	if (!cluster.empty() && !ident(cluster)) {
		throw Error(std::format("invalid cluster \"{}\"", cluster));
	}
	if (fact_ttl_days < 1 || fact_ttl_days > 365 || diagnosis_ttl_days < 1 || diagnosis_ttl_days > 365)
		throw Error("causality retention must be between 1 and 365 days");
	if (ttl_days <= 0) {
		throw Error("ttl_days must be positive");
	}
	if (max_open_conns <= 0) {
		throw Error("max_open_conns must be positive");
	}
	if (dial_timeout <= Duration(0) || query_timeout <= Duration(0)) {
		throw Error("dial_timeout and query_timeout must be positive");
	}
	if (max_execution_time <= Duration(0)) {
		throw Error("max_execution_time must be positive");
	}
	if (max_memory_usage == 0 || max_rows_to_group_by == 0) {
		throw Error("max_memory_usage and max_rows_to_group_by must be positive");
	}
}

void decode_fields(config::Fields& f, Options& o) {
	f("addrs", o.addrs)("database", o.database)("samples_table", o.samples_table)("events_table", o.events_table)(
	        "spans_table", o.spans_table)("cluster", o.cluster)("username", o.username)("password", o.password)(
	        "tls_ca_file", o.tls_ca_file)("ttl_days", o.ttl_days)("dial_timeout", o.dial_timeout)(
	        "query_timeout", o.query_timeout)("max_execution_time", o.max_execution_time)(
	        "max_memory_usage", o.max_memory_usage)("max_rows_to_group_by", o.max_rows_to_group_by)(
	        "max_open_conns", o.max_open_conns)("auto_migrate", o.auto_migrate)(
	        "causality_enabled", o.causality_enabled)("worker_jobs", o.worker_jobs)(
	        "worker_contract_revision", o.worker_contract_revision)("worker_payloads", o.worker_payloads)(
	        "fact_ttl_days", o.fact_ttl_days)("retain_batch_ref", o.retain_batch_ref)("live_routes", o.live_routes)(
	        "diagnosis_ttl_days", o.diagnosis_ttl_days)("update_causal_ttl", o.update_causal_ttl)(
	        "single_scan_small_window", o.single_scan_small_window);
}

std::vector<std::string> schema_statements(const Options& o) {
	std::string on_cluster, engine = "MergeTree", settings = "SETTINGS non_replicated_deduplication_window = 10000";
	if (!o.cluster.empty()) {
		on_cluster = " ON CLUSTER " + quote_ident(o.cluster);
		engine = "ReplicatedMergeTree";
		settings.clear();
	}
	auto db = quote_ident(o.database);
	std::vector<std::string> stmts{std::format("CREATE DATABASE IF NOT EXISTS {}{}", db, on_cluster)};
	for (const auto& t : tables(o)) {
		auto local = db + "." + quote_ident(o.local_name(t.name));
		std::string add = kAddColumns;
		if (t.name == o.events_table) {
			add += kAddEventColumns;
		}
		stmts.push_back(std::format("CREATE TABLE IF NOT EXISTS {}{} (\n{}\n) ENGINE = {}\n{}\n{}\n{}", local,
		                            on_cluster, t.columns, engine, t.order, t.extra, settings));
		if (!o.cluster.empty()) {
			stmts.push_back(
			        std::format("CREATE TABLE IF NOT EXISTS {}.{}{} AS {} ENGINE = Distributed({}, {}, {}, "
			                    "cityHash64(node))",
			                    db, quote_ident(t.name), on_cluster, local, quote_ident(o.cluster), db,
			                    quote_ident(o.local_name(t.name))));
		}
		stmts.push_back(std::format("ALTER TABLE {}{} {}", local, on_cluster, add));
		if (!o.cluster.empty()) {
			stmts.push_back(
			        std::format("ALTER TABLE {}.{}{} {}", db, quote_ident(t.name), on_cluster, add));
		}
	}
	{
		auto spans_local = db + "." + quote_ident(o.local_name(o.spans_table));
		stmts.push_back(std::format(
		        R"(CREATE TABLE IF NOT EXISTS {}{} (
	batch_id String,
	trace_id String,
	span_id String,
	parent_id String,
	service LowCardinality(String),
	name LowCardinality(String),
	start_time DateTime64(9, 'UTC'),
	end_time DateTime64(9, 'UTC'),
	duration_ns UInt64,
	attrs Map(LowCardinality(String), String),
	INDEX idx_trace trace_id TYPE bloom_filter(0.01) GRANULARITY 4
) ENGINE = {}
PARTITION BY toDate(start_time) ORDER BY (trace_id, start_time, span_id)
TTL toDateTime(start_time) + INTERVAL {} DAY
{})",
		        spans_local, on_cluster, engine, o.ttl_days, settings));
		if (!o.cluster.empty()) {
			stmts.push_back(
			        std::format("CREATE TABLE IF NOT EXISTS {}.{}{} AS {} ENGINE = Distributed({}, {}, {}, "
			                    "cityHash64(trace_id))",
			                    db, quote_ident(o.spans_table), on_cluster, spans_local,
			                    quote_ident(o.cluster), db, quote_ident(o.local_name(o.spans_table))));
		}
	}
	if (o.causality_enabled) {
		const std::vector<TableDef> causal{
		        {"causality_artifacts_v1",
		         "tenant String, id String, revision UInt64, cutoff Int64, kind UInt8, digest String, data "
		         "String, stored_at DateTime DEFAULT now()",
		         "PARTITION BY toDate(stored_at) ORDER BY (tenant,id,revision,kind,cutoff,digest)",
		         "TTL stored_at + INTERVAL 7 DAY"},
		        {"causality_events_v1",
		         "tenant String, job String, host String, source String, sequence UInt64, event_time Int64, "
		         "normalized UInt8, capability UInt8, received_ns Int64 DEFAULT "
		         "toUnixTimestamp64Nano(now64(9)), "
		         "stored_at DateTime DEFAULT now(), data String",
		         "PARTITION BY toDate(stored_at) ORDER BY (tenant, job, event_time, source, sequence)",
		         "TTL stored_at + INTERVAL 1 DAY"},
		        {"causality_resource_index_v1",
		         "tenant String, resource_ref String, valid_from_ns Int64, valid_until_ns Int64, "
		         "job String, source String, sequence UInt64, received_ns Int64, stored_at DateTime",
		         "PARTITION BY toDate(stored_at) ORDER BY "
		         "(tenant,resource_ref,valid_from_ns,job,source,sequence)",
		         "TTL stored_at + INTERVAL 1 DAY"},
		        {"causality_index_progress_v1",
		         "tenant String, job String, resource_ref String, salt UInt8, bucket Int64, "
		         "through_ns Int64, stored_at DateTime",
		         "PARTITION BY toDate(stored_at) ORDER BY (tenant,resource_ref,salt,bucket,job,through_ns)",
		         "TTL stored_at + INTERVAL 1 DAY"},
		        {"causality_resource_index_v2",
		         "tenant String, resource_ref String, salt UInt8, bucket Int64, valid_from_ns Int64, "
		         "valid_until_ns Int64, "
		         "job String, source String, sequence UInt64, received_ns Int64, stored_at DateTime",
		         "PARTITION BY toDate(stored_at) ORDER BY "
		         "(tenant,resource_ref,salt,bucket,valid_from_ns,job,source,sequence)",
		         "TTL stored_at + INTERVAL 1 DAY"},
		        {"causality_diagnoses_v1",
		         "tenant String, id String, job String, begin_ns Int64, end_ns Int64, kind UInt8, revision "
		         "UInt64, cutoff Int64, data String, "
		         "input_hash String, stored_at DateTime DEFAULT now()",
		         "PARTITION BY toDate(stored_at) ORDER BY (tenant, id, kind, revision)",
		         "TTL stored_at + INTERVAL 7 DAY"},
		        {"causality_lifecycle_v1",
		         "tenant String, job String, host String, resource_kind LowCardinality(String), "
		         "resource_id String, generation UInt64, action LowCardinality(String), event_time Int64, "
		         "stored_at DateTime DEFAULT now()",
		         "PARTITION BY toDate(stored_at) ORDER BY (tenant, job, resource_kind, resource_id, "
		         "generation)",
		         "TTL stored_at + INTERVAL 7 DAY"},
		        {"causality_edges_v1",
		         "tenant String, diagnosis_id String, revision UInt64, prerequisite_source String, "
		         "prerequisite_seq UInt64, dependent_source String, dependent_seq UInt64, "
		         "relation LowCardinality(String), grade LowCardinality(String), rule String, "
		         "reason String, stored_at DateTime DEFAULT now()",
		         "PARTITION BY toDate(stored_at) ORDER BY (tenant, diagnosis_id, revision, grade)",
		         "TTL stored_at + INTERVAL 7 DAY"},
		        {"causality_coverage_v1",
		         "tenant String, diagnosis_id String, revision UInt64, accepted_events UInt32, "
		         "duplicate_events UInt32, conflicting_ids UInt32, sources_with_gaps UInt32, "
		         "rejected_events UInt32, clock_quality LowCardinality(String), "
		         "stored_at DateTime DEFAULT now()",
		         "PARTITION BY toDate(stored_at) ORDER BY (tenant, diagnosis_id, revision)",
		         "TTL stored_at + INTERVAL 7 DAY"},
		};
		for (auto t : causal) {
			const bool facts = t.name == "causality_events_v1";
			t.extra = std::format(
			        "TTL stored_at + INTERVAL {} DAY",
			        (facts || t.name == "causality_resource_index_v1" ||
			         t.name == "causality_resource_index_v2" || t.name == "causality_index_progress_v1")
			                ? o.fact_ttl_days
			                : o.diagnosis_ttl_days);
			auto local = db + "." + quote_ident(o.local_name(t.name));
			stmts.push_back(std::format("CREATE TABLE IF NOT EXISTS {}{} ({}) ENGINE = {} {} {} {}", local,
			                            on_cluster, t.columns, engine, t.order, t.extra, settings));
			const auto extension =
			        facts ? " ADD COLUMN IF NOT EXISTS ingest_batch_ref String DEFAULT '', ADD COLUMN IF "
			                "NOT EXISTS contract_revision UInt32 DEFAULT 0, ADD COLUMN IF "
			                "NOT EXISTS event_end Int64 DEFAULT event_time, ADD COLUMN IF "
			                "NOT EXISTS links String, ADD COLUMN IF NOT EXISTS trace_key "
			                "String, ADD COLUMN IF NOT EXISTS context_kind UInt8, ADD COLUMN IF NOT EXISTS "
			                "gap_start Int64, ADD COLUMN IF NOT EXISTS gap_end Int64, ADD COLUMN IF NOT "
			                "EXISTS "
			                "provider LowCardinality(String) DEFAULT '', ADD COLUMN IF NOT EXISTS "
			                "payload_kind "
			                "LowCardinality(String) DEFAULT ''"
			        : t.name == "causality_diagnoses_v1"
			                ? " ADD COLUMN IF NOT EXISTS parent String, ADD "
			                  "COLUMN IF NOT EXISTS publication String, ADD COLUMN IF NOT EXISTS "
			                  "submitted_ns Int64 DEFAULT 0, ADD COLUMN IF NOT EXISTS publication_version "
			                  "UInt8 DEFAULT 0, ADD COLUMN IF NOT EXISTS sequence_closed UInt8 DEFAULT 0"
			        : t.name == "causality_artifacts_v1"
			                ? " ADD COLUMN IF NOT EXISTS reader_contract UInt32 DEFAULT 0, "
			                  "ADD COLUMN IF NOT EXISTS solver_model String, ADD COLUMN IF NOT EXISTS "
			                  "solver_rules String, ADD COLUMN IF NOT EXISTS reader_payloads String"
			                : "";
			if (*extension)
				stmts.push_back("ALTER TABLE " + local + on_cluster + extension);
			if (facts) {
				stmts.push_back("ALTER TABLE " + local + on_cluster +
				                " ADD INDEX IF NOT EXISTS idx_trace_key trace_key TYPE "
				                "bloom_filter(0.01) GRANULARITY 4");
			}
			if (o.update_causal_ttl)
				stmts.push_back("ALTER TABLE " + local + on_cluster + " MODIFY " + t.extra +
				                " SETTINGS materialize_ttl_after_modify=0");
			if (!o.cluster.empty()) {
				auto shard = (t.name == "causality_events_v1" || t.name == "causality_lifecycle_v1")
				                     ? "job"
				                     : "id";
				if (t.name == "causality_resource_index_v1")
					shard = "resource_ref";
				if (t.name == "causality_resource_index_v2" || t.name == "causality_index_progress_v1")
					shard = "resource_ref, salt, bucket";
				if (t.name == "causality_edges_v1" || t.name == "causality_coverage_v1") {
					shard = "diagnosis_id";
				}
				stmts.push_back(
				        std::format("CREATE TABLE IF NOT EXISTS {}.{}{} AS {} ENGINE = Distributed({}, "
				                    "{}, {}, cityHash64(tenant, {}))",
				                    db, quote_ident(t.name), on_cluster, local, quote_ident(o.cluster),
				                    db, quote_ident(o.local_name(t.name)), shard));
				if (*extension)
					stmts.push_back("ALTER TABLE " + db + "." + quote_ident(t.name) + on_cluster +
					                extension);
			}
		}
		auto table = [&](const std::string& name) { return db + "." + quote_ident(o.local_name(name)); };
		stmts.push_back(std::format(
		        "CREATE MATERIALIZED VIEW IF NOT EXISTS {}{} TO {} AS SELECT tenant, job, resource_ref, "
		        "salt, bucket, max(received_ns) AS through_ns, max(stored_at) AS stored_at "
		        "FROM {} GROUP BY tenant, job, resource_ref, salt, bucket",
		        table("causality_index_progress_mv_v1"), on_cluster, table("causality_index_progress_v1"),
		        table("causality_resource_index_v2")));
		// Each replica indexes inserts into its local facts table. Keep identifiers only and re-read the
		// immutable source row before returning candidates. No asynchronous population of historical rows.
		stmts.push_back(
		        std::format("CREATE MATERIALIZED VIEW IF NOT EXISTS {}{} TO {} AS SELECT tenant, "
		                    "arrayJoin(splitByChar(',', links)) AS resource_ref, event_time AS valid_from_ns, "
		                    "event_end AS valid_until_ns, job, source, sequence, received_ns, stored_at "
		                    "FROM {} WHERE links != '' AND normalized=1 AND payload_kind IN "
		                    "('topology_binding','storage_io','transfer_segment')",
		                    table("causality_resource_index_mv_v1"), on_cluster,
		                    table("causality_resource_index_v1"), table("causality_events_v1")));
		stmts.push_back(std::format(
		        "CREATE MATERIALIZED VIEW IF NOT EXISTS {}{} TO {} AS SELECT tenant, "
		        "arrayJoin(splitByChar(',', links)) AS resource_ref, "
		        "toUInt8(cityHash64(job,source,sequence)%16) AS salt, "
		        "intDiv(event_time,60000000000) AS bucket, event_time AS valid_from_ns,event_end AS "
		        "valid_until_ns,"
		        "job,source,sequence,received_ns,stored_at FROM {} WHERE links != '' AND normalized=1",
		        table("causality_resource_index_mv_v2"), on_cluster, table("causality_resource_index_v2"),
		        table("causality_events_v1")));
	}
	return stmts;
}

}  // namespace etrace::storage::clickhouse
