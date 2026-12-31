#include "agent/source/fact_pipeline.h"

#include <algorithm>
#include <limits>
#include <stdexcept>

#include "core/causality/ingest.h"
#include "platform/digest.h"
#include "platform/hex.h"

namespace etrace::agent {
namespace {
namespace v1 = causality::v1;
constexpr size_t kMaxSources = 1024;

bool source_terminal(const v1::Event& event) {
	const auto& m = event.coverage_manifest();
	return m.close_kind() == v1::CoverageManifest::NATURAL_COMPLETION &&
	       (m.scope().kind() == "cpu_scheduler" || m.scope().kind() == "storage_request");
}

bool source_record(const v1::Event& event) {
	return (event.provider() == "etrace-linux" && event.probe_source() == "sched_base" && !event.has_gap()) ||
	       (event.provider() == "etrace-storage" && event.has_storage_io() && event.has_execution_scope());
}

v1::ClockStamp* finish(v1::Event& e) {
	if (!causality::end(e))
		return nullptr;
	if (e.has_wait())
		return e.mutable_wait()->mutable_end();
	if (e.has_activity())
		return e.mutable_activity()->mutable_end();
	if (e.has_execution())
		return e.mutable_execution()->mutable_end();
	if (e.has_device_stall())
		return e.mutable_device_stall()->mutable_end();
	if (e.has_workload_phase())
		return e.mutable_workload_phase()->mutable_end();
	if (e.has_batch_membership())
		return e.mutable_batch_membership()->mutable_end();
	if (e.has_storage_io())
		return e.mutable_storage_io()->mutable_end();
	if (e.has_observation())
		return e.mutable_observation()->mutable_end();
	return nullptr;
}
}  // namespace

FactPipeline::FactPipeline(FactPipelineConfig cfg)
    : cfg_(std::move(cfg)), reorder_(cfg_.reorder_window_ns, cfg_.max_buffered_events) {
	if (cfg_.max_batch_events == 0 || cfg_.max_batch_events > causality::kFactBatchLimit ||
	    cfg_.max_batch_bytes > causality::kFactBatchBytes ||
	    cfg_.max_batch_bytes < FactPipelineConfig::min_batch_bytes || !cfg_.max_buffered_events ||
	    cfg_.max_buffered_bytes == 0) {
		throw std::invalid_argument("invalid fact pipeline budget");
	}
}

std::vector<v1::CoverageGap> delivery_gaps(const v1::FactBatch& batch, const std::string& reason) {
	std::vector<const v1::Event*> events;
	for (const auto& e : batch.events())
		if (!e.has_gap())
			events.push_back(&e);
	std::ranges::sort(events, {}, [](auto* e) { return causality::key(e->id()); });
	std::vector<v1::CoverageGap> gaps;
	for (auto* e : events) {
		const auto& id = e->id();
		if (gaps.empty() || gaps.back().affected_source() != id.source_instance() ||
		    id.sequence() - gaps.back().last_missing() > 1) {
			auto& gap = gaps.emplace_back();
			gap.set_first_missing(id.sequence());
			gap.set_affected_source(id.source_instance());
			gap.set_reason(reason);
		}
		auto& gap = gaps.back();
		gap.set_last_missing(id.sequence());
		if (e->stamp().has_normalized_ns()) {
			const auto* finish = causality::end(*e);
			auto t = e->stamp().normalized_ns(),
			     end = finish && finish->has_normalized_ns() ? finish->normalized_ns() : t;
			if (!gap.has_first_time_ns() || gap.first_time_ns() > t)
				gap.set_first_time_ns(t);
			if (!gap.has_last_time_ns() || gap.last_time_ns() < end)
				gap.set_last_time_ns(end);
		}
	}
	return gaps;
}
void FactPipeline::set_sync(TimeSync sync, std::optional<causality::ClockSample> host_sample) {
	std::lock_guard lock(mu_);
	if (sync.offset_ns < -60000000000LL || sync.offset_ns > 60000000000LL || sync.error_ns > 120000000000ULL)
		throw std::invalid_argument("invalid time synchronization bounds");
	if (host_sample)
		calibrator_.add_sample("monotonic", *host_sample);
	if (!sync_.source.empty() &&
	    (sync.source != sync_.source || sync.synced != sync_.synced ||
	     static_cast<uint64_t>(std::abs(sync.offset_ns - sync_.offset_ns)) > sync.error_ns + sync_.error_ns))
		++sync_epoch_;
	sync_ = std::move(sync);
}
uint64_t FactPipeline::epoch() const {
	std::lock_guard lock(mu_);
	return calibrator_.calibration("monotonic").epoch + sync_epoch_;
}

void FactPipeline::add_clock_sample(const std::string& domain, causality::ClockSample sample) {
	std::lock_guard lock(mu_);
	calibrator_.add_sample(domain, sample);
}

void FactPipeline::persisted(const v1::FactBatch& batch) {
	std::lock_guard lock(mu_);
	for (const auto& event : batch.events()) {
		if (source_record(event)) {
			if (auto it = source_counts_.find(event.id().source_instance()); it != source_counts_.end())
				++it->second.persisted;
			continue;
		}
		if (!event.has_activity() || event.activity().has_coverage_heartbeat())
			continue;
		auto it = activity_counts_.find(event.id().source_instance());
		if (it != activity_counts_.end())
			++it->second.persisted;
	}
}

void FactPipeline::update_persisted_counts(v1::FactBatch& batch) {
	if (!batch.events_size() ||
	    (!batch.events(0).activity().has_coverage_heartbeat() && !source_terminal(batch.events(0))))
		return;
	std::lock_guard lock(mu_);
	for (auto& event : *batch.mutable_events()) {
		if (source_terminal(event)) {
			auto& m = *event.mutable_coverage_manifest();
			const auto it = source_counts_.find(m.source());
			m.set_agent_persisted(it == source_counts_.end() ? 0 : it->second.persisted);
			continue;
		}
		if (!event.activity().has_coverage_heartbeat())
			continue;
		auto& pulse = *event.mutable_activity()->mutable_coverage_heartbeat();
		const auto it = activity_counts_.find(pulse.source());
		if (it != activity_counts_.end())
			pulse.set_agent_persisted(std::min(it->second.persisted, pulse.agent_received()));
	}
}

void FactPipeline::normalize(v1::ClockStamp& stamp) const {
	auto add_error = [&](uint64_t extra) {
		if (stamp.has_uncertainty_ns() && stamp.uncertainty_ns() <= UINT64_MAX - extra)
			stamp.set_uncertainty_ns(stamp.uncertainty_ns() + extra);
		else
			stamp.clear_uncertainty_ns();
	};
	const bool from_raw = !stamp.has_normalized_ns();
	if (from_raw) {
		const auto provider_error = stamp.uncertainty_ns();
		const auto domain = stamp.domain();
		calibrator_.apply(domain, stamp.raw_ns(), stamp);
		if (!stamp.calibration_epoch())
			stamp.set_calibration_epoch(1);
		add_error(provider_error);
		add_error(cfg_.clock_error_ns);
	}
	const auto host = calibrator_.calibration("monotonic");
	// A locally fitted monotonic stamp already carries the host epoch. SDK-normalized stamps do not.
	const auto bump = sync_epoch_ + (from_raw && stamp.domain() == "monotonic" ? 0 : host.epoch - 1);
	if (!stamp.calibration_epoch() || stamp.calibration_epoch() > UINT64_MAX - bump)
		stamp.set_calibration_epoch(0);
	else
		stamp.set_calibration_epoch(stamp.calibration_epoch() + bump);
	if (!stamp.has_normalized_ns())
		return;
	if (host.epoch > 1 && !host.calibrated)
		stamp.clear_uncertainty_ns();
	if (sync_.source.empty())
		return;
	if (!sync_.synced) {
		stamp.clear_uncertainty_ns();
		return;
	}
	add_error(sync_.error_ns);
	const auto t = stamp.normalized_ns();
	if ((sync_.offset_ns > 0 && t > INT64_MAX - sync_.offset_ns) ||
	    (sync_.offset_ns < 0 && t < INT64_MIN - sync_.offset_ns)) {
		stamp.clear_normalized_ns();
		stamp.clear_uncertainty_ns();
	} else {
		stamp.set_normalized_ns(t + sync_.offset_ns);
	}
}

causality::Status FactPipeline::emit(v1::Event event) {
	using causality::Status;
	std::lock_guard lock(mu_);
	if (event.host_id().empty())
		event.set_host_id(cfg_.host_id);
	if (event.job_id().empty())
		event.set_job_id(cfg_.job_id);
	if (event.host_id() != cfg_.host_id || event.job_id() != cfg_.job_id || !event.has_stamp())
		return Status::Invalid("event scope or timestamp");
	auto* id = event.mutable_id();
	const auto source = id->source_instance();
	if (source.empty() || source.size() > 256)
		return Status::Invalid("invalid source instance");
	if (!seq_by_source_.contains(source) && seq_by_source_.size() >= kMaxSources) {
		++dropped_;
		return Status::BudgetExhausted("fact source limit");
	}
	auto existing = seq_by_source_.find(source);
	const auto seq = existing == seq_by_source_.end() ? 0 : existing->second;
	if (!id->sequence()) {
		if (seq == std::numeric_limits<uint64_t>::max())
			return Status::Invalid("source sequence exhausted");
		id->set_sequence(seq + 1);
	}
	normalize(*event.mutable_stamp());
	if (auto* end = finish(event))
		normalize(*end);
	if (event.activity().has_coverage_heartbeat()) {
		auto& pulse = *event.mutable_activity()->mutable_coverage_heartbeat();
		if (pulse.has_watermark())
			normalize(*pulse.mutable_watermark());
		const auto it = activity_counts_.find(pulse.source());
		const auto counts = it == activity_counts_.end() ? DeliveryCounts{} : it->second;
		pulse.set_agent_received(counts.received);
		pulse.set_agent_persisted(counts.persisted);
	}
	if (event.has_coverage_manifest() && event.coverage_manifest().has_watermark())
		normalize(*event.mutable_coverage_manifest()->mutable_watermark());
	if (source_terminal(event)) {
		auto& m = *event.mutable_coverage_manifest();
		const auto it = source_counts_.find(m.source());
		const auto counts = it == source_counts_.end() ? DeliveryCounts{} : it->second;
		m.set_agent_received(counts.received);
		m.set_agent_persisted(counts.persisted);
	}
	if (!causality::valid(event))
		return Status::Invalid("invalid fact");
	seq_by_source_[source] = std::max(seq, id->sequence());
	if (event.provider() == "etrace-cupti" && event.has_activity() && !event.activity().has_coverage_heartbeat())
		++activity_counts_[source].received;
	if (source_record(event))
		++source_counts_[source].received;
	auto size = event.ByteSizeLong();
	if (reorder_.buffered() >= cfg_.max_buffered_events || size > cfg_.max_buffered_bytes - bytes_) {
		++dropped_;
		auto& g = gaps_[source];
		if (!g.has_gap()) {
			g.set_schema_version(1);
			g.set_job_id(cfg_.job_id);
			g.set_host_id(cfg_.host_id);
			g.set_provider(event.provider());
			*g.mutable_stamp() = event.stamp();
			*g.mutable_id() = *id;
			g.mutable_gap()->set_first_missing(id->sequence());
			g.mutable_gap()->set_affected_source(source);
			if (event.stamp().has_normalized_ns())
				g.mutable_gap()->set_first_time_ns(event.stamp().normalized_ns());
			g.mutable_gap()->set_reason("reorder_buffer_overflow");
		}
		g.mutable_gap()->set_first_missing(std::min(id->sequence(), g.gap().first_missing()));
		g.mutable_gap()->set_last_missing(std::max(id->sequence(), g.gap().last_missing()));
		if (event.stamp().has_normalized_ns()) {
			const auto* finish = causality::end(event);
			auto t = event.stamp().normalized_ns();
			const auto last =
			        finish && finish->has_normalized_ns() ? std::max(t, finish->normalized_ns()) : t;
			if (!g.gap().has_first_time_ns() || g.gap().first_time_ns() > t)
				g.mutable_gap()->set_first_time_ns(t);
			if (!g.gap().has_last_time_ns() || g.gap().last_time_ns() < last)
				g.mutable_gap()->set_last_time_ns(last);
		}
		return Status::BudgetExhausted("reorder window buffer full");
	}
	if (!event.has_gap()) {
		auto& tracker = epoch_trackers_[source];
		auto track_status = tracker.observe(id->sequence(), sha256_hex(event.SerializeAsString()));
		if (!track_status.ok())
			return track_status;
	}
	if (!reorder_.push(std::move(event)))
		throw std::logic_error("reorder capacity changed");
	bytes_ += size;
	const bool was_ready = batch_ready();
	++pending_events_;
	pending_bytes_ += size;
	if (!was_ready && batch_ready())
		ready_.notify_one();
	return Status::Ok();
}

bool FactPipeline::batch_ready() const {
	return flush_requested_ || pending_events_ >= cfg_.max_batch_events || pending_bytes_ >= cfg_.max_batch_bytes;
}

bool FactPipeline::wait_for_batch(std::stop_token stop, std::chrono::nanoseconds delay) {
	std::unique_lock lock(mu_);
	if (cfg_.reorder_window_ns && (reorder_.buffered() >= cfg_.max_batch_events || bytes_ >= cfg_.max_batch_bytes))
		delay = std::min(delay, std::chrono::nanoseconds(cfg_.reorder_window_ns));
	return ready_.wait_for(lock, stop, delay, [this] { return batch_ready(); });
}

causality::Status FactPipeline::flush(std::stop_token stop) {
	if (stop.stop_requested())
		return causality::Status::Unavailable("flush cancelled");
	std::lock_guard lock(mu_);
	flush_requested_ = true;
	ready_.notify_one();
	return causality::Status::Ok();
}

std::vector<v1::FactBatch> FactPipeline::drain_batches(int64_t now_ns) {
	std::vector<causality::ReorderWindow::Output> ready;
	std::map<std::string, v1::Event> gaps;
	std::map<std::string, v1::Event> reserved_gaps;
	{
		std::lock_guard lock(mu_);
		ready = flush_requested_ ? reorder_.flush_all() : reorder_.drain_ready(now_ns);
		flush_requested_ = false;
		// A threshold can wake us before the reorder watermark permits delivery.
		pending_events_ = pending_bytes_ = 0;
		for (const auto& item : ready)
			bytes_ -= item.event.ByteSizeLong();
		gaps.swap(gaps_);
		reserved_gaps.swap(reserved_gaps_);
	}
	std::vector<v1::FactBatch> out;
	struct Pending {
		size_t index = 0;
		size_t bytes = 0;
	};
	// A collector may reject a new payload without invalidating the entire legacy batch.
	std::map<std::pair<uint32_t, int>, Pending> pending;
	auto append = [&](v1::Event e) {
		const int feature =
		        e.payload_case() >= v1::Event::kDeviceStall ? static_cast<int>(e.payload_case()) : 0;
		auto& group = pending[{e.contract_revision(), feature}];
		// Reserve space for the final varint and nested protobuf lengths after earlier batches commit.
		const size_t cost =
		        e.ByteSizeLong() + 4 + ((e.activity().has_coverage_heartbeat() || source_terminal(e)) ? 16 : 0);
		if (!group.bytes || static_cast<size_t>(out[group.index].events_size()) >= cfg_.max_batch_events ||
		    group.bytes + cost > cfg_.max_batch_bytes) {
			group.index = out.size();
			auto& batch = out.emplace_back();
			batch.set_batch_id(random_hex(16));
			group.bytes = batch.ByteSizeLong();
		}
		*out[group.index].add_events() = std::move(e);
		group.bytes += cost;
	};
	std::vector<v1::Event*> pulses;
	for (auto& item : ready) {
		if (item.event.activity().has_coverage_heartbeat() || source_terminal(item.event))
			pulses.push_back(&item.event);
		else
			append(std::move(item.event));
	}
	for (auto& [_, gap] : gaps)
		append(std::move(gap));
	for (auto& [_, gap] : reserved_gaps)
		append(std::move(gap));
	// A terminal pulse and its activity can leave reorder together. Only the spool can confirm delivery.
	pending.clear();
	for (auto* pulse : pulses)
		append(std::move(*pulse));
	return out;
}

void FactPipeline::record_pre_sequence_loss(std::string_view source, std::string_view reason, uint64_t count,
                                            causality::CoverageInterval conservative_window) {
	if (source.empty() || count == 0)
		return;
	std::lock_guard lock(mu_);
	const std::string key(source);
	epoch_trackers_[key].record_pre_sequence_drop(count, conservative_window);
	if (reserved_gaps_.size() >= 256 && !reserved_gaps_.contains(key)) {
		unclosed_gap_overflow_ = true;
		return;
	}
	auto& g = reserved_gaps_[key];
	if (!g.has_gap()) {
		uint64_t& delivery_seq = seq_by_source_["delivery"];
		if (delivery_seq == std::numeric_limits<uint64_t>::max()) {
			unclosed_gap_overflow_ = true;
			reserved_gaps_.erase(key);
			return;
		}
		g.set_schema_version(1);
		g.set_job_id(cfg_.job_id);
		g.set_host_id(cfg_.host_id);
		g.set_provider("etrace-agent");
		g.mutable_id()->set_source_instance("delivery");
		g.mutable_id()->set_sequence(++delivery_seq);
		g.mutable_stamp()->set_domain(sync_.synced ? "unix" : "monotonic");
		g.mutable_stamp()->set_calibration_epoch(std::max<uint64_t>(1, sync_epoch_));
		g.mutable_stamp()->set_raw_ns(std::max<int64_t>(0, conservative_window.begin_ns));
		normalize(*g.mutable_stamp());
		g.mutable_gap()->set_affected_source(key);
		g.mutable_gap()->set_reason(std::string(reason));
	}
	if (conservative_window.begin_ns < conservative_window.end_ns) {
		if (!g.gap().has_first_time_ns() || g.gap().first_time_ns() > conservative_window.begin_ns)
			g.mutable_gap()->set_first_time_ns(conservative_window.begin_ns);
		if (!g.gap().has_last_time_ns() || g.gap().last_time_ns() < conservative_window.end_ns)
			g.mutable_gap()->set_last_time_ns(conservative_window.end_ns);
	}
}

void FactPipeline::record_tail_unclosed(std::string_view source, std::string_view reason, uint64_t untried_count,
                                        causality::CoverageInterval conservative_window) {
	if (source.empty())
		return;
	std::lock_guard lock(mu_);
	const std::string key(source);
	const std::string tail_key = key + "#tail";
	epoch_trackers_[key].record_tail_abort(untried_count, conservative_window);
	if (reserved_gaps_.size() >= 256 && !reserved_gaps_.contains(tail_key)) {
		unclosed_gap_overflow_ = true;
		return;
	}
	auto& g = reserved_gaps_[tail_key];
	if (!g.has_gap()) {
		uint64_t& delivery_seq = seq_by_source_["delivery"];
		if (delivery_seq == std::numeric_limits<uint64_t>::max()) {
			unclosed_gap_overflow_ = true;
			reserved_gaps_.erase(tail_key);
			return;
		}
		g.set_schema_version(1);
		g.set_job_id(cfg_.job_id);
		g.set_host_id(cfg_.host_id);
		g.set_provider("etrace-agent");
		g.mutable_id()->set_source_instance("delivery");
		g.mutable_id()->set_sequence(++delivery_seq);
		g.mutable_stamp()->set_domain(sync_.synced ? "unix" : "monotonic");
		g.mutable_stamp()->set_calibration_epoch(std::max<uint64_t>(1, sync_epoch_));
		g.mutable_stamp()->set_raw_ns(std::max<int64_t>(0, conservative_window.begin_ns));
		normalize(*g.mutable_stamp());
		g.mutable_gap()->set_affected_source(key);
		g.mutable_gap()->set_reason(std::string(reason));
	}
	if (conservative_window.begin_ns < conservative_window.end_ns) {
		if (!g.gap().has_first_time_ns() || g.gap().first_time_ns() > conservative_window.begin_ns)
			g.mutable_gap()->set_first_time_ns(conservative_window.begin_ns);
		if (!g.gap().has_last_time_ns() || g.gap().last_time_ns() < conservative_window.end_ns)
			g.mutable_gap()->set_last_time_ns(conservative_window.end_ns);
	}
}

causality::EpochAuditResult FactPipeline::finalize_source_epoch(std::string_view source,
                                                                std::optional<uint64_t> expected_terminal_seq) const {
	std::lock_guard lock(mu_);
	const std::string key(source);
	const auto seq_it = seq_by_source_.find(key);
	const uint64_t assigned = seq_it == seq_by_source_.end() ? 0 : seq_it->second;
	const uint64_t terminal = expected_terminal_seq.value_or(assigned);
	const auto tracker_it = epoch_trackers_.find(key);
	causality::EpochAuditResult audit;
	if (tracker_it == epoch_trackers_.end()) {
		audit.status = terminal == 0 ? causality::LedgerStatus::complete : causality::LedgerStatus::partial;
		if (terminal > 0)
			audit.missing_ranges.push_back({1, terminal});
	} else {
		audit = tracker_it->second.finalize(terminal);
	}
	if (unclosed_gap_overflow_ || gaps_.contains(key)) {
		if (audit.status == causality::LedgerStatus::complete)
			audit.status = causality::LedgerStatus::partial;
		audit.unclosed_tail = true;
	}
	return audit;
}

}  // namespace etrace::agent
