#include "capture/batch_tap.h"

#include <google/protobuf/json/json.h>
#include <algorithm>
#include <map>

#include "agent/delivery/flow_control.h"
#include "core/causality/facts.h"
#include "platform/digest.h"
#include "platform/hex.h"
#include "recorder/coverage.h"
#include "toolkit/window_builder.h"
#include "wire/wire.h"

namespace etrace::capture {

BatchTap::BatchTap(Append append, size_t limit, storage::Writer* downstream, ProfileMode mode)
    : append_(std::move(append)), mode_(mode), limit_(limit), downstream_(downstream) {}

void BatchTap::deliver(pb::FrameKind kind, std::string_view bytes, const std::string& id, const std::string& stream) {
	if (mode_ == ProfileMode::best_effort && defer_.load() && kind == pb::BATCH) {
		++lost_;
		return;
	}
	try {
		append_(kind, bytes, id, stream);
	} catch (const recorder::ArchiveLimit&) {
		if (mode_ == ProfileMode::required)
			throw;
		++lost_;
	}
}

void BatchTap::write_batch(const model::Batch& batch) {
	etrace::v1::Batch encoded;
	wire::to_proto(batch, encoded);
	auto write = [&](const etrace::v1::Batch& b) { deliver(pb::BATCH, b.SerializeAsString(), b.id(), "profile"); };
	if (encoded.ByteSizeLong() <= limit_)
		write(encoded);
	else {
		size_t dropped = 0;
		for (const auto& part : agent::delivery::split_batch(encoded, limit_, dropped))
			write(part.batch());
		lost_.fetch_add(dropped);
	}
	if (downstream_)
		downstream_->write_batch(batch);
	std::map<uint32_t, Summary::Wait> waits;
	for (const auto& s : batch.offcpu) {
		auto& w = waits[s.task.tid];
		w.tid = s.task.tid;
		w.comm = s.task.comm;
		w.blocked_ns += std::min(UINT64_MAX - w.blocked_ns, s.blocked_ns);
		w.count += std::min(UINT64_MAX - w.count, s.count);
	}
	std::vector<Summary::Wait> top;
	for (auto& [_, w] : waits)
		top.push_back(std::move(w));
	auto n = std::min<size_t>(10, top.size());
	std::partial_sort(top.begin(), top.begin() + n, top.end(), [](const auto& a, const auto& b) {
		return a.blocked_ns != b.blocked_ns ? a.blocked_ns > b.blocked_ns : a.tid < b.tid;
	});
	top.resize(n);
	std::lock_guard lock(mutex_);
	summary_.top = std::move(top);
	summary_.end = batch.window_end;
	summary_.events += batch.events.size();
	summary_.samples += batch.offcpu.size();
	++summary_.batches;
}

Summary BatchTap::summary() const {
	std::lock_guard lock(mutex_);
	return summary_;
}

void BatchTap::open_waits(const doctor::Window& window, const model::Resource& resource) {
	for (const auto& event : window.blocked) {
		model::Batch b;
		b.resource = resource;
		b.id = random_hex(16);
		b.window_start = window.start;
		b.window_end = window.end;
		b.events.push_back(event);
		etrace::v1::Batch encoded;
		wire::to_proto(b, encoded);
		pb::OpenWaitSnapshot snapshot;
		snapshot.set_batch(encoded.SerializeAsString());
		snapshot.set_open_wait(true);
		snapshot.set_lower_bound_ns(std::max<int64_t>(0, event.duration().count()));
		if (snapshot.ByteSizeLong() > limit_)
			++lost_;
		else
			deliver(pb::OPEN_WAIT_SNAPSHOT, snapshot.SerializeAsString(), b.id, "open");
	}
}

void RecordLedger::append(pb::FrameKind kind, std::string_view raw, const std::string& id, const std::string& stream) {
	auto& row = streams_[stream];
	if (row.stream_id().empty()) {
		row.set_stream_id(stream);
		row.set_generation(1);
		row.set_first_seq(1);
		row.set_session_id(writer_.metadata().session_id());
	}
	pb::FrameEntry entry;
	entry.set_session_id(row.session_id());
	entry.set_kind(kind);
	entry.set_stream_id(stream);
	entry.set_generation(row.generation());
	entry.set_batch_or_object_id(id);
	entry.set_required(true);
	entry.set_received_begin_ns(unix_nano(now()));
	entry.set_received_end_ns(entry.received_begin_ns());
	entry.set_first_seq(row.last_seq() + 1);
	entry.set_last_seq(entry.first_seq());
	entry.set_index_quality("receive_only");
	writer_.append(entry, raw);
	row.set_last_seq(entry.last_seq());
	row.set_cutoff_ns(entry.received_end_ns());
	++archived_;
	if (kind == pb::BATCH || kind == pb::OPEN_WAIT_SNAPSHOT)
		observed_.insert("offcpu");
	if (kind != pb::FACT_BATCH)
		return;
	causality::v1::FactBatch batch;
	if (!batch.ParseFromArray(raw.data(), raw.size()))
		throw Error("cannot decode local fact batch");
	for (const auto& event : batch.events()) {
		if (event.has_gap()) {
			const auto* reason = event.gap().reason() == "gpu_identity_incomplete"
			                             ? "gpu_identity_incomplete"
			                             : "fact_coverage_gap";
			auto& meta = writer_.metadata();
			if (std::ranges::find(meta.gaps(), reason) == meta.gaps().end())
				meta.add_gaps(reason);
		}
		if (const auto source = recorder::observed_source(event); !source.empty())
			observed_.emplace(source);
	}
	if (truncated_ || raw.size() > (16 << 20) - bytes_ || batch.events_size() > 50000 - events_) {
		truncated_ = true;
		return;
	}
	events_ += batch.events_size();
	bytes_ += raw.size();
	evidence_.push_back(std::move(batch));
}

void RecordLedger::seal(uint64_t profile_loss, uint64_t fact_loss) {
	auto& meta = writer_.metadata();
	for (const auto& expected : meta.expected_sources()) {
		if (!observed_.contains(expected) &&
		    std::ranges::find(meta.missing_sources(), expected) == meta.missing_sources().end()) {
			meta.add_missing_sources(expected);
			meta.add_gaps("missing_source:" + expected);
		}
	}
	if (profile_loss)
		meta.add_gaps("profile_delivery_loss");
	if (fact_loss)
		meta.add_gaps("fact_delivery_loss");
	seal_windows(writer_, evidence_, truncated_);
	pb::CoverageLedger ledger;
	ledger.set_persisted(archived_);
	ledger.set_archived(archived_);
	ledger.set_interrupted(meta.interrupted());
	*ledger.mutable_gaps() = meta.gaps();
	for (auto& [stream, row] : streams_) {
		row.set_lost(stream == "facts" ? fact_loss : stream == "profile" ? profile_loss : 0);
		row.set_termination(meta.interrupted() ? "interrupted" : "record_cutoff");
		row.set_continuous(!row.lost() && !meta.interrupted() && meta.gaps().empty());
		*ledger.add_streams() = std::move(row);
	}
	writer_.append(pb::COVERAGE_LEDGER, ledger.SerializeAsString(), meta.session_id(), "coverage");
}

void seal_windows(recorder::ArchiveWriter& writer, const std::vector<causality::v1::FactBatch>& batches,
                  bool truncated) {
	auto& meta = writer.metadata();
	if (truncated)
		meta.add_gaps("window_input_truncated");
	causality::v1::EventId target;
	if (!meta.target().empty()) {
		if (!google::protobuf::json::JsonStringToMessage(meta.target(), &target).ok() ||
		    !causality::valid(target))
			throw recorder::InvalidArchive("invalid local incident target");
		const auto observed = std::ranges::any_of(batches, [&](const auto& batch) {
			return std::ranges::any_of(batch.events(), [&](const auto& event) {
				return causality::key(event.id()) == causality::key(target) && causality::valid(event);
			});
		});
		if (!observed) {
			meta.add_gaps("trigger_target_missing");
			meta.set_reason("no_eligible_target");
			return;
		}
	}
	auto windows =
	        toolkit::build_windows(batches, meta.tenant(), meta.job_id(), target, truncated || meta.gaps_size());
	for (const auto& window : windows) {
		auto bytes = window.SerializeAsString();
		writer.append(pb::WINDOW_INPUT, bytes, sha256_hex(bytes), "window");
	}
	if (windows.empty())
		meta.set_reason("no_eligible_target");
}
}  // namespace etrace::capture
