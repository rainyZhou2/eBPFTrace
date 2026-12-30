#include "recorder/history_internal.h"

#include <algorithm>
#include <chrono>

namespace etrace::recorder {
namespace {
using namespace std::chrono;
constexpr uint64_t ns_per_ms = 1000000;
constexpr uint64_t max_window_ms = 86400000;
constexpr auto late_horizon = duration_cast<nanoseconds>(30s).count();
constexpr size_t max_watches = 128;
constexpr uint32_t max_revision = 32;

bool in_bounds(const pb::CaptureMetadata& meta) {
	return meta.trigger_monotonic_ns() > 0 && meta.trigger_unix_ns() > 0 &&
	       meta.trigger_monotonic_ns() <
	               INT64_MAX - static_cast<int64_t>(max_window_ms * ns_per_ms) - late_horizon &&
	       meta.trigger_unix_ns() < INT64_MAX - static_cast<int64_t>(max_window_ms * ns_per_ms) &&
	       meta.available_before_ms() <= max_window_ms && meta.actual_after_ms() <= max_window_ms;
}
}  // namespace

std::string internal::revision_uuid(const std::string& parent_digest) {
	return io::hex(io::digest("local-revision/" + parent_digest)).substr(0, 32);
}

bool overlaps_cutoff(const internal::Pin& pin, const internal::Record& record) {
	const auto& meta = pin.metadata();
	const auto& entry = record.entry();
	if (!in_bounds(meta) || entry.event_begin_ns() <= 0 || entry.session_id() != meta.session_id())
		return false;
	const auto begin = meta.trigger_unix_ns() - static_cast<int64_t>(meta.available_before_ms() * ns_per_ms);
	const auto end = meta.trigger_unix_ns() + static_cast<int64_t>(meta.actual_after_ms() * ns_per_ms);
	if (entry.kind() == pb::BATCH)
		return entry.event_begin_ns() <= end && entry.event_end_ns() >= begin;
	return (entry.kind() == pb::FACT_BATCH || entry.kind() == pb::PLAN_JOURNAL) &&
	       entry.event_begin_ns() >= begin && entry.event_end_ns() <= end;
}

fs::path History::Impl::revision_path(const std::string& id, uint32_t revision) const {
	return revision == 1 ? archive(id)
	                     : options.state_dir / "revisions" / (id + ".r" + std::to_string(revision) + ".etrace");
}

void History::Impl::watch(const internal::Pin& pin, uint64_t through) {
	const auto& meta = pin.metadata();
	if (!same_scope(meta) || !in_bounds(meta) || meta.revision() >= max_revision || meta.interrupted())
		return;
	const auto now = monotonic_ns();
	std::erase_if(revisions, [&](const auto& entry) {
		return entry.first != publishing && entry.second.pin.segments().empty() &&
		       now - entry.second.pin.end_ns() > late_horizon;
	});
	if (now - pin.end_ns() > late_horizon)
		return;
	if (revisions.size() >= max_watches && !revisions.contains(meta.incident_id())) {
		gaps.insert("late_watch_budget_exhausted");
		return;
	}
	auto& revision = revisions[meta.incident_id()];
	revision.through = through;
	revision.pin.set_begin_ns(pin.begin_ns());
	revision.pin.set_end_ns(pin.end_ns());
	*revision.pin.mutable_metadata() = meta;
	revision.pin.mutable_metadata()->clear_segment_ids();
	revision.pin.mutable_metadata()->clear_window_ids();
	revision.pin.clear_segments();
}

void History::Impl::observe_late(const internal::Record& record) {
	if (record.scope_key() != scope || record.entry().event_begin_ns() <= 0)
		return;
	for (auto& [_, revision] : revisions) {
		auto& pin = revision.pin;
		if (record.ingest_seq() <= revision.through || record.monotonic_ns() <= pin.end_ns() ||
		    record.monotonic_ns() - pin.end_ns() > late_horizon || !overlaps_cutoff(pin, record))
			continue;
		const auto& segment = record.entry().segment_id();
		if (pin.segments().empty() || pin.segments(pin.segments_size() - 1) != segment)
			pin.add_segments(segment);
	}
}

bool History::Impl::revision_ready(const std::string& id) const {
	const auto it = revisions.find(id);
	return it != revisions.end() && !it->second.pin.segments().empty() && published.contains(id) &&
	       !pins.contains(id) && id != publishing;
}

void History::Impl::restore_revision(const ArchiveReader& reader) {
	const auto& meta = reader.metadata();
	revisions.erase(meta.incident_id());
	if (!same_scope(meta) || !in_bounds(meta))
		return;
	internal::Pin pin;
	*pin.mutable_metadata() = meta;
	pin.set_begin_ns(meta.trigger_monotonic_ns() - static_cast<int64_t>(meta.available_before_ms() * ns_per_ms));
	pin.set_end_ns(meta.trigger_monotonic_ns() + static_cast<int64_t>(meta.actual_after_ms() * ns_per_ms));
	uint64_t through = 0;
	for (const auto& frame : reader.index().frames())
		through = std::max(through, frame.last_seq());
	watch(pin, through);
}
}  // namespace etrace::recorder
