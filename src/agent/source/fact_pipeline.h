#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <map>
#include <mutex>
#include <optional>
#include <stop_token>
#include <string>
#include <unordered_map>
#include <vector>

#include "agent/source/time_sync.h"
#include "causality/v1/service.pb.h"
#include "core/causality/clock.h"
#include "core/causality/contracts.h"
#include "core/causality/epoch_ledger.h"

namespace etrace::agent {

struct FactPipelineConfig {
	static constexpr size_t default_batch_events = 2048;
	static constexpr size_t default_batch_bytes = 8 << 20;
	static constexpr size_t min_batch_bytes = 65536 + 64;
	std::string host_id;
	std::string job_id;
	uint64_t reorder_window_ns = 50000000;
	size_t max_buffered_events = 16384;
	size_t max_batch_events = default_batch_events;
	size_t max_buffered_bytes = 32 << 20;
	size_t max_batch_bytes = default_batch_bytes;
	uint64_t clock_error_ns = 0;
};

std::vector<causality::v1::CoverageGap> delivery_gaps(const causality::v1::FactBatch& batch, const std::string& reason);

// Thread-safe bounded event sink that assigns monotonic per-source sequences,
// applies clock calibration, reorders events within a bounded watermark window,
// and emits explicit CoverageGap records on capacity drops.
class FactPipeline final : public causality::IEventSink {
public:
	explicit FactPipeline(FactPipelineConfig cfg);

	causality::Status emit(causality::v1::Event event) override;
	causality::Status flush(std::stop_token st) override;
	bool wait_for_batch(std::stop_token stop, std::chrono::nanoseconds delay);

	void persisted(const causality::v1::FactBatch& batch);
	void update_persisted_counts(causality::v1::FactBatch& batch);
	void set_sync(TimeSync sync, std::optional<causality::ClockSample> host_sample = {});
	uint64_t epoch() const;
	void add_clock_sample(const std::string& domain, causality::ClockSample sample);
	std::vector<causality::v1::FactBatch> drain_batches(int64_t now_ns);
	uint64_t dropped_count() const noexcept { return dropped_.load(std::memory_order_relaxed); }

	void record_pre_sequence_loss(std::string_view source, std::string_view reason, uint64_t count,
	                              causality::CoverageInterval conservative_window);
	void record_tail_unclosed(std::string_view source, std::string_view reason, uint64_t untried_count,
	                          causality::CoverageInterval conservative_window);
	causality::EpochAuditResult finalize_source_epoch(
	        std::string_view source, std::optional<uint64_t> expected_terminal_seq = std::nullopt) const;

private:
	bool batch_ready() const;
	void normalize(causality::v1::ClockStamp& stamp) const;
	FactPipelineConfig cfg_;
	mutable std::mutex mu_;
	std::condition_variable_any ready_;
	TimeSync sync_;
	uint64_t sync_epoch_ = 0;
	causality::ClockCalibrator calibrator_;
	causality::ReorderWindow reorder_;
	struct DeliveryCounts {
		uint64_t received = 0, persisted = 0;
	};
	std::unordered_map<std::string, DeliveryCounts> activity_counts_, source_counts_;
	std::unordered_map<std::string, uint64_t> seq_by_source_;
	std::unordered_map<std::string, causality::BoundedSequenceTracker> epoch_trackers_;
	std::atomic<uint64_t> dropped_{0};
	std::map<std::string, causality::v1::Event> gaps_;
	std::map<std::string, causality::v1::Event> reserved_gaps_;
	size_t bytes_ = 0;
	size_t pending_events_ = 0, pending_bytes_ = 0;
	bool flush_requested_ = false;
	bool unclosed_gap_overflow_ = false;
};

}  // namespace etrace::agent
