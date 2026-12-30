#include "toolkit/coverage_receipt.h"

#include "platform/hex.h"
#include "toolkit/inventory_document.h"
#include "toolkit/replay_service.h"

namespace etrace::toolkit {
namespace {
using inventory::decimal;
using inventory::field;
using Json = nlohmann::json;
constexpr size_t max_sources = 8192, max_gaps = 8192;

int64_t timestamp(const Json& value) {
	const auto n = decimal(value.get_ref<const std::string&>());
	if (n > INT64_MAX)
		throw InvalidInput("coverage timestamp overflow");
	return static_cast<int64_t>(n);
}

causality::CoverageWindow window(const Json& entry, size_t& remaining) {
	causality::CoverageWindow w{{timestamp(entry.at("begin_ns")), timestamp(entry.at("end_ns"))},
	                            decimal(field(entry, "uncertainty_ns")),
	                            {}};
	const auto& holes = entry.at("gaps");
	if (w.range.begin_ns >= w.range.end_ns || w.uncertainty_ns > 60000000000ULL || !holes.is_array() ||
	    holes.size() > remaining)
		throw InvalidInput("invalid coverage extent or gap limit");
	remaining -= holes.size();
	for (const auto& gap : holes) {
		if (!gap.is_array() || gap.size() != 2)
			throw InvalidInput("invalid coverage gap");
		auto& hole = w.missing.emplace_back(timestamp(gap.at(0)), timestamp(gap.at(1)));
		if (hole.begin_ns < hole.end_ns && hole.begin_ns >= w.range.begin_ns && hole.end_ns <= w.range.end_ns)
			continue;
		throw InvalidInput("gap outside declared stream");
	}
	return w;
}
}  // namespace

CoverageReceipt::CoverageReceipt(const std::filesystem::path& path, const std::string& digest,
                                 const RunInventory& run) try {
	if (!is_lower_hex(digest, 64))
		throw InvalidInput("coverage requires a pinned SHA-256 digest");
	auto doc = inventory::read(path, digest);
	const auto& j = doc.body;
	if (!j.is_object() || j.size() != 5 || j.at("schema") != "etrace.coverage/v1" ||
	    j.at("inventory_digest") != run.digest)
		throw InvalidInput("coverage receipt scope mismatch");
	const auto& streams = j.at("streams");
	if (!streams.is_array() || streams.empty() || streams.size() > max_sources)
		throw InvalidInput("invalid required stream count");
	observer_ = field(j, "observer");
	digest_ = digest;
	cutoff_ns_ = timestamp(j.at("received_cutoff_ns"));
	size_t remaining = max_gaps;
	for (const auto& s : streams) {
		if (!s.is_object() || s.size() != 14 || !s.at("closed").is_boolean())
			throw InvalidInput("invalid coverage declaration");
		Source source{};
		source.rank = inventory::rank_number(s.at("rank"));
		source.instance = field(s, "source_instance");
		source.provider = field(s, "provider");
		source.archive_id = field(s, "archive_id");
		source.session_id = field(s, "session_id");
		source.epoch = decimal(field(s, "epoch"));
		source.first = decimal(field(s, "first_seq"));
		source.last = decimal(field(s, "last_seq"));
		const auto persisted = field(s, "persisted_seq");
		source.persisted = persisted == "0" ? 0 : decimal(persisted);
		source.closed = s.at("closed").get<bool>();
		source.window = window(s, remaining);
		if (!run.expected.contains(source.rank) || !is_lower_hex(source.archive_id, 64) ||
		    source.last < source.first || source.persisted > source.last || sources_.contains(source.instance))
			throw InvalidInput("invalid or duplicate required source");
		by_rank_.emplace(source.rank, source.instance);
		auto id = source.instance;
		sources_.emplace(std::move(id), std::move(source));
	}
} catch (const Json::exception&) {
	throw InvalidInput("invalid coverage receipt JSON");
}

bool CoverageReceipt::declares(uint32_t rank) const {
	return by_rank_.contains(rank);
}

void CoverageReceipt::block(Source& source, const char* reason) {
	source.blocked = true;
	blockers_.insert(reason);
}

void CoverageReceipt::bind(const Member& member, const recorder::ArchiveReader& reader, const ClockSamples& clocks) {
	const auto& meta = reader.metadata();
	const auto [begin, end] = by_rank_.equal_range(member.rank);
	for (auto it = begin; it != end; ++it) {
		auto& s = sources_.at(it->second);
		if (s.archive_id != reader.id() || s.session_id != meta.session_id())
			throw InvalidInput("coverage archive binding mismatch");
		if (!meta.has_rank() || meta.inventory_digest().empty() || meta.process_generation().empty() ||
		    meta.interrupted() || meta.gaps_size() || meta.missing_sources_size() ||
		    !reader.unknown_kinds().empty())
			block(s, "coverage_incomplete_input");
		if (!clocks.covers(s.epoch, s.window))
			block(s, "coverage_clock_bounds");
		if (s.window.range.end_ns > cutoff_ns_)
			block(s, "coverage_after_cutoff");
		if (!s.closed || s.persisted != s.last)
			block(s, "coverage_open_stream");
		s.bound = true;
	}
}

void CoverageReceipt::observe(uint32_t rank, const recorder::pb::FrameEntry& frame, const causality::v1::Event& event,
                              const ClockSamples& clocks) {
	// The attestor can have its own stream, independent of the source whose delivery it reports.
	auto report = [&](const std::string& source, const char* reason) {
		auto affected = sources_.find(source);
		if (affected != sources_.end())
			block(affected->second, reason);
		else if (source.empty() && by_rank_.contains(rank))
			blockers_.insert("coverage_unscoped_loss");
	};
	if (event.has_gap()) {
		report(event.gap().affected_source(), "coverage_reported_loss");
	} else if (event.has_coverage_manifest()) {
		const auto& m = event.coverage_manifest();
		if (m.sampled() || m.dropped())
			report(m.source(), "coverage_reported_loss");
		if (m.close_kind() == causality::v1::CoverageManifest::NATURAL_COMPLETION &&
		    ((m.has_agent_received() && m.has_agent_persisted() && m.agent_persisted() != m.agent_received()) ||
		     (m.has_event_count() && m.has_agent_received() && m.agent_received() != m.event_count()) ||
		     (m.has_event_count() && m.has_agent_persisted() && m.agent_persisted() != m.event_count())))
			report(m.source(), "coverage_persistence_mismatch");
	} else if (event.activity().has_coverage_heartbeat()) {
		const auto& pulse = event.activity().coverage_heartbeat();
		if (pulse.dropped() || pulse.invalidated())
			report(pulse.source(), "coverage_reported_loss");
		if ((pulse.has_agent_received() && pulse.agent_received() != pulse.event_count()) ||
		    (pulse.has_agent_persisted() && pulse.agent_persisted() > pulse.event_count()))
			report(pulse.source(), "coverage_persistence_mismatch");
	}
	auto it = sources_.find(event.id().source_instance());
	if (it == sources_.end())
		return;
	auto& s = it->second;
	if (rank != s.rank || event.provider() != s.provider)
		throw InvalidInput("coverage event source mismatch");
	if (frame.session_id() != s.session_id)
		block(s, "coverage_frame_session_mismatch");
	const auto latest = clocks.latest_receive_time(frame.received_end_ns());
	if (!latest || !clocks.latest_receive_time(frame.received_begin_ns()))
		block(s, "coverage_receive_time_unknown");
	else if (*latest > cutoff_ns_)
		block(s, "coverage_received_after_cutoff");
	for (auto* stamp : {&event.stamp(), causality::end(event)}) {
		if (!stamp)
			continue;
		if (stamp->calibration_epoch() != s.epoch || !causality::time_range(*stamp) ||
		    (stamp == &event.stamp() && stamp->normalized_ns() == s.window.range.end_ns) ||
		    stamp->normalized_ns() < s.window.range.begin_ns ||
		    stamp->normalized_ns() > s.window.range.end_ns || stamp->uncertainty_ns() > s.window.uncertainty_ns)
			block(s, "coverage_event_bounds");
	}
	if (event.has_gap())
		block(s, "coverage_reported_loss");
}

void CoverageReceipt::finish(recorder::pb::CoverageLedger& ledger, recorder::pb::MergeProvenance& provenance,
                             std::set<std::string>& gaps) {
	if (cutoff_ns_ > provenance.cutoff_ns())
		throw InvalidInput("observer cutoff after merge seal");
	auto& result = *provenance.mutable_coverage();
	result.set_receipt_sha256(digest_);
	result.set_observer(observer_);
	result.set_received_cutoff_ns(cutoff_ns_);
	result.set_scope("declared_streams_only");
	result.set_required_streams(static_cast<uint32_t>(sources_.size()));
	std::vector<causality::CoverageWindow> matches;
	for (auto& stream : *ledger.mutable_streams()) {
		auto it = sources_.find(stream.stream_id());
		if (it == sources_.end())
			continue;
		auto& s = it->second;
		if (!s.bound)
			throw InvalidInput("unbound coverage source");
		if (stream.first_seq() != s.first || stream.last_seq() != s.last ||
		    stream.termination() == "sequence_gap")
			block(s, "coverage_sequence_mismatch");
		stream.set_session_id(s.session_id);
		stream.set_clock_epoch(s.epoch);
		stream.set_persisted_through(s.persisted);
		stream.set_cutoff_ns(cutoff_ns_);
		stream.set_termination(s.blocked ? "receipt_incomplete" : "receipt_matched");
		stream.set_continuous(!s.blocked && s.window.missing.empty());
		if (!s.blocked)
			matches.push_back(std::move(s.window));
		sources_.erase(it);
	}
	if (!sources_.empty())
		blockers_.insert("coverage_missing_source");
	result.set_matched_streams(static_cast<uint32_t>(matches.size()));
	if (blockers_.empty()) {
		for (auto span : causality::common_coverage(matches)) {
			auto& interval = *result.add_intervals();
			interval.set_begin_ns(span.begin_ns);
			interval.set_end_ns(span.end_ns);
		}
		if (result.intervals().empty())
			blockers_.insert("coverage_empty_intersection");
	}
	for (const auto& reason : blockers_) {
		result.add_blockers(reason);
		ledger.add_gaps(reason);
		gaps.insert(reason);
	}
}
}  // namespace etrace::toolkit
