#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "causality/v1/diagnosis.pb.h"
#include "core/causality/ingest.h"
#include "platform/error.h"

namespace etrace::causality {

inline constexpr int64_t kMaxWindowNs = 3600LL * 1000000000;

// Synchronous window reads on one dispatch thread share accounting across job slices.
struct WindowReadUsage {
	uint64_t bytes = 0;
	uint64_t queries = 0;
	uint64_t missing = 0;
	bool saturated = false;
};

struct Job {
	std::string id;
	v1::DiagnosisRequest request;
	uint64_t revision = 0;
	int64_t input_cutoff = 0;
	std::string previous_input_hash;
	uint32_t attempts = 0;
	std::string trace_filter;
	int64_t oldest_pending_ns = 0;
	int64_t previous_snapshot_cutoff = 0;
	int64_t queued_ns = -1;
	int64_t previous_cutoff = 0;
	std::shared_ptr<WindowReadUsage> window_reads;
};

struct Followup {
	std::string id;
	uint32_t round = 0;
	bool automatic = false;
};
struct Artifact {
	std::string digest;
	std::string data;
};
enum class ArtifactKind : uint8_t {
	input = 1,
	calibration = 2,
	simulation = 3,
	plan_outcome = 4,
	impact_request = 5,
	publication = 6,
	plan = 7,
	shard_input = 8,
	shard_result = 9
};
class RequestConflict : public Error {
public:
	RequestConflict() : Error("idempotency key is already bound to another request") {}
};
class SnapshotRetentionExceeded : public Error {
public:
	SnapshotRetentionExceeded() : Error("missing snapshot beyond configured retention") {}
};
class InvalidSnapshot : public Error {
public:
	InvalidSnapshot() : Error("invalid committed input snapshot") {}
};

struct TopologyCandidates {
	std::vector<std::string> jobs, topology_refs, boundaries;
	int64_t processed_until_ns = 0;
	std::vector<uint8_t> missing_shards{};
	std::vector<v1::ImpactIndexStatus::PhysicalShard> physical_shards{};
};

class Repository : public FactWriter {
public:
	virtual int64_t snapshot_expiration(int64_t) const { return 0; }
	virtual TopologyCandidates candidates(std::string_view, const v1::ImpactRequest&) {
		return {{}, {}, {"resource_index_unavailable"}};
	}
	virtual v1::PlanAssignment probe_plan(std::string_view tenant, const v1::PlanRequest& request) = 0;
	virtual void save_artifact(std::string_view tenant, std::string_view id, uint64_t revision, int64_t cutoff,
	                           ArtifactKind kind, const Artifact& artifact) = 0;
	virtual std::vector<Artifact> artifacts(std::string_view tenant, std::string_view id, uint64_t revision,
	                                        int64_t cutoff, ArtifactKind kind, size_t limit) = 0;
	virtual std::vector<Artifact> active_calibrations(std::string_view, uint64_t, const std::vector<std::string>&) {
		return {};
	}
	virtual void fail_job(std::string_view tenant, const Job& job, std::string_view reason, int64_t retry_ns) = 0;
	virtual std::vector<Followup> followups(std::string_view tenant, std::string_view parent,
	                                        std::string_view job = {}) = 0;
	virtual void submit(std::string_view tenant, std::string_view id, const v1::DiagnosisRequest& request) = 0;
	virtual std::vector<v1::Event> capabilities(std::string_view tenant, std::string_view node,
	                                            std::string_view job = {}) = 0;
	virtual bool cancelled(std::string_view tenant, std::string_view id) = 0;
	virtual bool cancel(std::string_view tenant, std::string_view id) = 0;
	virtual std::optional<v1::Diagnosis> diagnosis(std::string_view tenant, std::string_view id,
	                                               std::optional<uint64_t> revision = {}) = 0;
	virtual std::optional<v1::WindowInput> snapshot(std::string_view /*tenant*/, std::string_view /*id*/,
	                                                uint64_t /*revision*/, size_t /*max_events*/,
	                                                size_t /*max_bytes*/) {
		return std::nullopt;
	}
	virtual std::vector<Job> pending(std::string_view tenant, size_t limit) = 0;
	virtual v1::WindowInput load(std::string_view tenant, const Job& job, size_t max_events, size_t max_bytes) = 0;
	virtual void publish(std::string_view tenant, const Job& job, const v1::Diagnosis& diagnosis,
	                     std::string_view input_hash) = 0;
};

}  // namespace etrace::causality
