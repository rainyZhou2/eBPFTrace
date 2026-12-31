#pragma once

#include <condition_variable>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "platform/config.h"
#include "storage/evidence.h"
#include "storage/window_partitions.h"

namespace clickhouse {
class Client;
}

namespace etrace::storage::clickhouse {

struct LiveRoute {
	std::string tenant, job, cluster_uid;
	uint64_t epoch = 0;
	unsigned buckets = 0;
	int64_t begin_ns = 0, end_ns = 0;
	bool events_v2_read = false, events_v2_write = false;
};
void decode_fields(config::Fields&, LiveRoute&);
struct Options {
	std::vector<std::string> addrs;
	std::string database = "etrace";
	std::string samples_table = "offcpu_samples";
	std::string events_table = "offcpu_events";
	std::string spans_table = "otel_spans";
	std::string cluster;
	std::string username;
	std::string password;
	std::string tls_ca_file;
	int ttl_days = 7;
	int fact_ttl_days = 1;
	int diagnosis_ttl_days = 7;
	bool update_causal_ttl = false;
	bool retain_batch_ref = false;
	std::vector<LiveRoute> live_routes;
	Duration dial_timeout = 5s;
	// query_timeout bounds each send and receive on a connection so a
	// stalled server cannot block a writer or reader forever.
	Duration query_timeout = 60s;
	// Server-side read budgets. max_execution_time is enforced by
	// ClickHouse; max_memory_usage and max_rows_to_group_by reject queries
	// that would exhaust a replica.
	Duration max_execution_time = 30s;
	uint64_t max_memory_usage = uint64_t{1} << 30;
	uint64_t max_rows_to_group_by = 2000000;
	int max_open_conns = 16;
	bool auto_migrate = true;
	bool causality_enabled = false;
	bool single_scan_small_window = false;
	std::vector<std::string> worker_jobs;
	std::vector<std::string> worker_payloads;
	uint32_t worker_contract_revision = 1;

	void validate() const;
	std::string local_name(const std::string& t) const { return cluster.empty() ? t : t + "_local"; }
};

void decode_fields(config::Fields& f, Options& o);

std::string quote_ident(const std::string& s);
// schema_statements returns the idempotent DDL that creates or upgrades
// the database and tables.
std::vector<std::string> schema_statements(const Options& o);

// Store writes to and reads from ClickHouse over the native protocol, with
// a bounded pool of connections spread round robin over addrs.
class Store : public storage::Store,
              public causality::Repository,
              public causality::WindowPartitions,
              public EvidenceReader {
public:
	explicit Store(Options o);
	~Store() override;

	// write_batch inserts into each table with a per-table deduplication
	// token, so a retry after a partial failure only fills in what is
	// missing.
	void write_batch(const model::Batch& b) override;
	void write_spans(std::string_view batch_id, const std::vector<TraceSpan>& spans) override;
	std::vector<ChainValue> offcpu_chains(const ChainQuery& q) override;
	std::vector<Event> events(const EventQuery& q) override;
	EvidenceLookup lookup_evidence(const EvidenceKey& key) override;
	void visit_events(const EventQuery& q, const EventVisitor& visit) override;
	std::vector<TraceSpan> trace_spans(std::string_view trace_id) override;
	std::vector<TraceRecord> search_traces(const TraceSearch& q) override;
	void ping(Duration timeout) override;
	void close() override;

	void migrate();
	void execute(const std::string& sql);
	void verify_schema();

	int64_t snapshot_expiration(int64_t cutoff) const override;
	causality::TopologyCandidates candidates(std::string_view tenant,
	                                         const causality::v1::ImpactRequest& request) override;
	void write_facts(std::string_view tenant, const causality::v1::FactBatch& batch) override;
	causality::v1::PlanAssignment probe_plan(std::string_view tenant,
	                                         const causality::v1::PlanRequest& request) override;
	void save_artifact(std::string_view tenant, std::string_view id, uint64_t revision, int64_t cutoff,
	                   causality::ArtifactKind kind, const causality::Artifact& artifact) override;
	std::vector<causality::Artifact> artifacts(std::string_view tenant, std::string_view id, uint64_t revision,
	                                           int64_t cutoff, causality::ArtifactKind kind, size_t limit) override;
	std::vector<causality::Artifact> active_calibrations(std::string_view tenant, uint64_t revision,
	                                                     const std::vector<std::string>& digests) override;
	void fail_job(std::string_view tenant, const causality::Job& job, std::string_view reason,
	              int64_t retry_ns) override;
	std::vector<causality::Followup> followups(std::string_view tenant, std::string_view parent,
	                                           std::string_view job = {}) override;
	void submit(std::string_view tenant, std::string_view id,
	            const causality::v1::DiagnosisRequest& request) override;
	std::vector<causality::v1::Event> capabilities(std::string_view tenant, std::string_view node,
	                                               std::string_view job = {}) override;
	bool cancelled(std::string_view tenant, std::string_view id) override;
	bool cancel(std::string_view tenant, std::string_view id) override;
	std::optional<causality::v1::Diagnosis> diagnosis(std::string_view tenant, std::string_view id,
	                                                  std::optional<uint64_t> revision) override;
	std::optional<causality::v1::WindowInput> snapshot(std::string_view tenant, std::string_view id,
	                                                   uint64_t revision, size_t max_events,
	                                                   size_t max_bytes) override;
	std::vector<causality::Job> pending(std::string_view tenant, size_t limit) override;
	causality::v1::WindowInput load(std::string_view tenant, const causality::Job& job, size_t max_events,
	                                size_t max_bytes) override;
	void publish(std::string_view tenant, const causality::Job& job, const causality::v1::Diagnosis& diagnosis,
	             std::string_view input_hash) override;

	causality::Inventory inventory(std::string_view, const causality::Job&, size_t, size_t) override;
	causality::v1::WindowInput load_partition(std::string_view, const causality::Job&, size_t, size_t, size_t,
	                                          size_t, size_t) override;
	causality::v1::WindowInput load_sources(std::string_view, const causality::Job&,
	                                        const std::vector<std::string>&, size_t, size_t) override;

private:
	void verify_routes();
	std::string fact_table(std::string_view tenant, std::string_view job = {}) const;
	void write_block(std::string_view tenant, const causality::v1::FactBatch&, const LiveRoute*);
	void mirror_batch(const LiveRoute&, const std::string& token);
	causality::v1::WindowInput read_window(std::string_view, const causality::Job&, size_t, size_t,
	                                       const std::string& filter, bool leaf);
	class Lease;
	void read_events(const EventQuery& q, const EventVisitor& visit, const EvidenceKey* evidence);
	void verify_publication(std::string_view tenant, std::string_view id, const causality::v1::Diagnosis& report,
	                        bool historical = false);
	std::string qualified(std::string_view name) const;
	std::string command_state(std::string_view tenant, std::string_view id, uint8_t kind);
	void append_diagnosis(std::string_view tenant, std::string_view id, uint8_t kind, uint64_t revision,
	                      int64_t cutoff, const std::string& data,
	                      const causality::v1::DiagnosisRequest* request = nullptr,
	                      std::string_view input_hash = {}, bool sequence_closed = false);

	friend class Lease;
	std::unique_ptr<::clickhouse::Client> connect(Duration dial, Duration io);
	Lease acquire();
	std::string query_settings() const;
	void give_back(std::unique_ptr<::clickhouse::Client> c);

	Options opts_;
	std::string samples_;
	std::string events_;
	std::string spans_;
	std::mutex mu_;
	std::condition_variable cv_;
	std::vector<std::unique_ptr<::clickhouse::Client>> idle_;
	int open_ = 0;
	bool closed_ = false;
};

}  // namespace etrace::storage::clickhouse
