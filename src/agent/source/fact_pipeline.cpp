#include "agent/source/fact_pipeline.h"

#include <algorithm>
#include <limits>
#include <stdexcept>

#include "core/causality/ingest.h"
#include "platform/hex.h"

namespace etrace::agent {
namespace {
namespace v1 = causality::v1;
constexpr size_t kMaxSources = 1024;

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
	return e.mutable_observation()->mutable_end();
}
}  // namespace

FactPipeline::FactPipeline(FactPipelineConfig cfg)
    : cfg_(std::move(cfg)), reorder_(cfg_.reorder_window_ns, cfg_.max_buffered_events) {
	if (cfg_.max_batch_events == 0 || cfg_.max_batch_events > causality::kFactBatchLimit ||
	    cfg_.max_batch_bytes > causality::kFactBatchBytes || cfg_.max_batch_bytes < 65536 + 64 ||
	    !cfg_.max_buffered_events || cfg_.max_buffered_bytes == 0) {
		throw std::invalid_argument("invalid fact pipeline budget");
	}
}

void FactPipeline::add_clock_sample(const std::string& domain, causality::ClockSample sample) {
	std::lock_guard lock(mu_);
	calibrator_.add_sample(domain, sample);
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
	auto normalize = [&](v1::ClockStamp* stamp) {
		if (!stamp || stamp->has_normalized_ns())
			return;
		auto domain = stamp->domain();
		calibrator_.apply(domain, stamp->raw_ns(), *stamp);
		// Preserve uncalibrated device time without inventing a wall clock.
		if (!stamp->calibration_epoch())
			stamp->set_calibration_epoch(1);
		if (stamp->has_uncertainty_ns())
			stamp->set_uncertainty_ns(std::max(stamp->uncertainty_ns(), cfg_.clock_error_ns));
	};
	normalize(event.mutable_stamp());
	normalize(finish(event));
	if (!causality::valid(event))
		return Status::Invalid("invalid fact");
	seq_by_source_[source] = std::max(seq, id->sequence());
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
			g.mutable_gap()->set_reason("reorder_buffer_overflow");
		}
		g.mutable_gap()->set_last_missing(id->sequence());
		return Status::BudgetExhausted("reorder window buffer full");
	}
	if (!reorder_.push(std::move(event)))
		throw std::logic_error("reorder capacity changed");
	bytes_ += size;
	return Status::Ok();
}

causality::Status FactPipeline::flush(std::stop_token stop) {
	if (stop.stop_requested())
		return causality::Status::Unavailable("flush cancelled");
	std::lock_guard lock(mu_);
	flush_requested_ = true;
	return causality::Status::Ok();
}

std::vector<v1::FactBatch> FactPipeline::drain_batches(int64_t now_ns) {
	std::vector<causality::ReorderWindow::Output> ready;
	std::map<std::string, v1::Event> gaps;
	{
		std::lock_guard lock(mu_);
		ready = flush_requested_ ? reorder_.flush_all() : reorder_.drain_ready(now_ns);
		flush_requested_ = false;
		for (const auto& item : ready)
			bytes_ -= item.event.ByteSizeLong();
		gaps.swap(gaps_);
	}
	std::vector<v1::FactBatch> out;
	size_t bytes = 0;
	auto append = [&](v1::Event e) {
		// Length-delimited field tag and size take at most four bytes for 64 KiB.
		const size_t cost = e.ByteSizeLong() + 4;
		if (out.empty() || static_cast<size_t>(out.back().events_size()) >= cfg_.max_batch_events ||
		    bytes + cost > cfg_.max_batch_bytes) {
			auto& batch = out.emplace_back();
			batch.set_batch_id(random_hex(16));
			bytes = batch.ByteSizeLong();
		}
		*out.back().add_events() = std::move(e);
		bytes += cost;
	};
	for (auto& item : ready)
		append(std::move(item.event));
	for (auto& [_, gap] : gaps)
		append(std::move(gap));
	return out;
}

}  // namespace etrace::agent
