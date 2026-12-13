#include "agent/source/fact_pipeline.h"

#include <format>

namespace etrace::agent {

FactPipeline::FactPipeline(FactPipelineConfig cfg)
    : cfg_(std::move(cfg)), reorder_(cfg_.reorder_window_ns, cfg_.max_buffered_events) {}

void FactPipeline::add_clock_sample(const std::string& domain, causality::ClockSample sample) {
	std::lock_guard lock(mu_);
	calibrator_.add_sample(domain, sample);
}

causality::Status FactPipeline::emit(causality::v1::Event event) {
	std::lock_guard lock(mu_);
	if (event.host_id().empty()) {
		event.set_host_id(cfg_.host_id);
	}
	if (event.job_id().empty()) {
		event.set_job_id(cfg_.job_id);
	}
	if (event.id().source_instance().empty()) {
		event.mutable_id()->set_source_instance("agent-default");
	}
	auto& seq = seq_by_source_[event.id().source_instance()];
	if (event.id().sequence() == 0) {
		event.mutable_id()->set_sequence(++seq);
	} else {
		seq = std::max(seq, event.id().sequence());
	}

	if (event.has_stamp() && !event.stamp().has_normalized_ns()) {
		const auto domain = event.stamp().domain().empty() ? std::string("monotonic") : event.stamp().domain();
		calibrator_.apply(domain, event.stamp().raw_ns(), *event.mutable_stamp());
	}

	if (!reorder_.push(std::move(event))) {
		dropped_.fetch_add(1, std::memory_order_relaxed);
		if (pending_gap_first_ == 0) {
			pending_gap_first_ = seq;
		}
		pending_gap_last_ = seq;
		return causality::Status::BudgetExhausted("reorder window buffer full");
	}
	return causality::Status::Ok();
}

causality::Status FactPipeline::flush(std::stop_token) {
	return causality::Status::Ok();
}

std::vector<causality::v1::FactBatch> FactPipeline::drain_batches(int64_t now_ns) {
	std::lock_guard lock(mu_);
	auto ready = reorder_.drain_ready(now_ns);
	std::vector<causality::v1::FactBatch> batches;
	if (ready.empty() && pending_gap_first_ == 0) {
		return batches;
	}

	causality::v1::FactBatch current;
	current.set_batch_id(std::format("{}-{}", cfg_.host_id, ++batch_counter_));

	if (pending_gap_first_ != 0) {
		auto* gap_ev = current.add_events();
		auto& seq = seq_by_source_["agent-pipeline"];
		gap_ev->mutable_id()->set_source_instance("agent-pipeline");
		gap_ev->mutable_id()->set_sequence(++seq);
		gap_ev->set_schema_version(1);
		gap_ev->set_host_id(cfg_.host_id);
		gap_ev->set_job_id(cfg_.job_id);
		gap_ev->set_provider("etrace-agent");
		calibrator_.apply("monotonic", static_cast<uint64_t>(std::max<int64_t>(now_ns, 0)),
		                  *gap_ev->mutable_stamp());
		auto* gap = gap_ev->mutable_gap();
		gap->set_first_missing(pending_gap_first_);
		gap->set_last_missing(pending_gap_last_);
		gap->set_reason("reorder_buffer_overflow");
		pending_gap_first_ = 0;
		pending_gap_last_ = 0;
	}

	for (auto& item : ready) {
		if (static_cast<size_t>(current.events_size()) >= cfg_.max_batch_events) {
			batches.push_back(std::move(current));
			current = causality::v1::FactBatch{};
			current.set_batch_id(std::format("{}-{}", cfg_.host_id, ++batch_counter_));
		}
		*current.add_events() = std::move(item.event);
	}
	if (current.events_size() > 0) {
		batches.push_back(std::move(current));
	}
	return batches;
}

}  // namespace etrace::agent
