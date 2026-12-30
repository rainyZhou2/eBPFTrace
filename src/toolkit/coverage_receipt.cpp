#include "toolkit/coverage_receipt.h"

#include <algorithm>
#include <tuple>
#include "platform/hex.h"
#include "recorder/validate.h"
#include "toolkit/inventory_document.h"
#include "toolkit/replay_service.h"

namespace etrace::toolkit {
namespace {
using inventory::decimal;
using inventory::field;
using Json = nlohmann::json;
constexpr size_t max_sources = 8192, max_gaps = 8192;

bool binding_only(const google::protobuf::RepeatedPtrField<std::string>& gaps) {
	return gaps.size() == 1 && gaps.Get(0) == kUnverifiedDeviceProcess;
}

bool recorded_delivery(const recorder::ArchiveReader& reader, const recorder::pb::CoverageLedger& ledger) {
	const auto& session = reader.metadata().session_id();
	if (!binding_only(ledger.gaps()) || !ledger.archived())
		return false;
	uint64_t facts = 0;
	for (const auto& frame : reader.index().frames()) {
		if (frame.kind() != recorder::pb::FACT_BATCH)
			continue;
		++facts;
		if (frame.session_id() != session || frame.stream_id() != "facts" || frame.generation() != 1 ||
		    frame.first_seq() != facts || frame.last_seq() != facts)
			return false;
	}
	bool found = false;
	uint64_t count = 0;
	for (const auto& row : ledger.streams()) {
		if (row.session_id() != session || row.generation() != 1 || row.first_seq() != 1 || !row.last_seq() ||
		    row.last_seq() > ledger.archived() - count || row.termination() != "record_cutoff")
			return false;
		count += row.last_seq();
		if (row.stream_id() == "facts") {
			if (found || row.last_seq() != facts)
				return false;
			found = true;
		}
	}
	return found && count == ledger.archived();
}

bool device_witness(const causality::v1::Event& event, const recorder::pb::CoverageIntersection::Authority& cut,
                    bool require_process) {
	const auto begin = causality::time_range(event.stamp());
	if (!begin)
		return false;
	const auto* finish = causality::end(event);
	if (!finish)
		return !require_process && begin->earliest >= cut.begin_ns() && begin->latest < cut.end_ns();
	const auto end = causality::time_range(*finish);
	if (!end || begin->latest >= end->earliest)
		return false;
	if (!require_process)
		return begin->latest < cut.end_ns() && end->earliest > cut.begin_ns();
	const auto& activity = event.activity();
	const auto& kind = activity.activity_kind();
	return event.provider() == "etrace-cupti" && event.execution_scope().has_device() &&
	       (kind == "cuda_kernel" || kind == "cuda_nccl_kernel" || kind == "cuda_memcpy") &&
	       begin->earliest >= cut.begin_ns() && end->latest <= cut.end_ns();
}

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
	const bool scoped = j.at("schema") == "etrace.coverage/v2";
	if (!j.is_object() || j.size() != (scoped ? 6u : 5u) || (!scoped && j.at("schema") != "etrace.coverage/v1") ||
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
		if (!s.is_object() || s.size() != (scoped ? 18u : 14u) || !s.at("closed").is_boolean())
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
		if (scoped) {
			source.stream_id = field(s, "stream_id");
			source.generation = decimal(field(s, "generation"));
			const auto received = field(s, "received_seq");
			const auto through = received == "0" ? uint64_t{} : decimal(received);
			if (through > source.last || through < source.persisted)
				throw InvalidInput("impossible coverage persistence frontier");
			if (field(s, "termination") != "natural_completion" || through != source.last)
				block(source, "coverage_unconfirmed_termination");
			if (observer_ == source.instance || observer_ == source.session_id ||
			    observer_ == source.provider)
				throw InvalidInput("coverage receipt must be independent of producers");
		}
		by_rank_.emplace(source.rank, source.instance);
		auto id = source.instance;
		sources_.emplace(std::move(id), std::move(source));
	}
	if (!scoped)
		return;
	const auto& proof = j.at("authority");
	const auto& members = proof.at("members");
	if (!proof.is_object() || proof.size() != 10 || field(proof, "tenant") != run.tenant ||
	    field(proof, "job_id") != run.job_id || field(proof, "run_id") != run.run_id ||
	    field(proof, "group_uuid") != run.group_uuid || field(proof, "membership_epoch") != run.membership_epoch ||
	    !members.is_array() || members.empty() || members.size() > max_sources)
		throw InvalidInput("authority membership scope mismatch");
	authority_.set_membership_ref(field(proof, "membership_ref"));
	authority_.set_ownership_ref(field(proof, "ownership_ref"));
	authority_.set_begin_ns(timestamp(proof.at("begin_ns")));
	authority_.set_end_ns(timestamp(proof.at("end_ns")));
	authority_.set_members(static_cast<uint32_t>(members.size()));
	if (authority_.begin_ns() >= authority_.end_ns() || authority_.end_ns() > cutoff_ns_)
		throw InvalidInput("invalid authority cut");
	std::set<std::string> devices;
	std::set<std::tuple<std::string, std::string, uint32_t>> processes;
	for (const auto& item : members) {
		const auto rank = inventory::rank_number(item.at("rank"));
		if (!item.is_object() || item.size() != 11 || !run.expected.contains(rank))
			throw InvalidInput("unexpected authority member");
		const auto host = field(item, "host_id");
		const auto boot = field(item, "boot_id");
		const auto authorization = field(item, "authorization_ref");
		Owner owner{inventory::rank_number(item.at("target_pid")), field(item, "device"),
		            field(item, "process_generation"), decimal(field(item, "generation"))};
		if (!owner.pid || observer_ == host || !processes.emplace(host, boot, owner.pid).second ||
		    !devices.insert(owner.device).second || !owners_.emplace(rank, owner).second)
			throw InvalidInput("duplicate or invalid exclusive device owner");
		const auto begin = timestamp(item.at("owner_begin_ns")), end = timestamp(item.at("owner_end_ns"));
		if (begin >= end)
			throw InvalidInput("invalid ownership interval");
		if (begin > authority_.begin_ns() || end < authority_.end_ns() || field(item, "mode") != "exclusive")
			blockers_.insert("coverage_ownership_incomplete");
		const auto it = run.inputs.find(rank);
		if (it == run.inputs.end() || !declares(rank)) {
			blockers_.insert("coverage_member_incomplete");
			continue;
		}
		const auto& expected = it->second;
		if (host != expected.host_id || boot != expected.boot_id ||
		    owner.process_generation != expected.process_generation || owner.device != expected.device ||
		    owner.generation != expected.generation || authorization != expected.authorization_ref)
			throw InvalidInput("authority and rank inventory disagree");
	}
	if (members.size() != run.expected.size())
		blockers_.insert("coverage_member_incomplete");
} catch (const Json::exception&) {
	throw InvalidInput("invalid coverage receipt JSON");
}

bool CoverageReceipt::verified_cut() const {
	return verified_cut_;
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
	const bool pending = owners_.contains(member.rank) && binding_only(meta.gaps());
	if (!owners_.empty()) {
		auto owner = owners_.find(member.rank);
		if (owner == owners_.end()) {
			blockers_.insert("coverage_member_incomplete");
		} else if (owner->second.pid != meta.target_pid() ||
		           owner->second.process_generation != meta.process_generation()) {
			throw InvalidInput("authority process identity mismatch");
		}
		if (meta.effective_policy().empty())
			blockers_.insert("coverage_missing_capture_policy");
		if (pending) {
			owner->second.process_scope = meta.scope();
			if (!meta.scope().starts_with("pidns:") ||
			    std::ranges::find(meta.expected_sources(), "sdk") == meta.expected_sources().end())
				blockers_.insert("coverage_missing_process_scope");
		}
		bool found = false;
		for (const auto& frame : reader.index().frames()) {
			if (frame.kind() != recorder::pb::COVERAGE_LEDGER)
				continue;
			recorder::pb::CoverageLedger ledger;
			recorder::validation::parse(ledger, reader.read(frame.ordinal()));
			if (ledger.interrupted() ||
			    (pending ? (found || !recorded_delivery(reader, ledger)) : ledger.gaps_size() != 0) ||
			    ledger.persisted() != ledger.archived() ||
			    std::ranges::any_of(ledger.streams(),
			                        [](const auto& stream) { return stream.lost() != 0; }))
				blockers_.insert("coverage_input_loss");
			found = true;
		}
		if (pending && !found)
			blockers_.insert("coverage_missing_record_ledger");
	}
	const auto [begin, end] = by_rank_.equal_range(member.rank);
	for (auto it = begin; it != end; ++it) {
		auto& s = sources_.at(it->second);
		if (s.archive_id != reader.id() || s.session_id != meta.session_id())
			throw InvalidInput("coverage archive binding mismatch");
		if (!meta.has_rank() || meta.inventory_digest().empty() || meta.process_generation().empty() ||
		    meta.interrupted() || (meta.gaps_size() && !pending) || meta.missing_sources_size() ||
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

void CoverageReceipt::observe_owner(const recorder::pb::FrameEntry& frame, const causality::v1::Event& event,
                                    Source& source) {
	const auto it = owners_.find(source.rank);
	if (it == owners_.end())
		return;
	auto& owner = it->second;
	if (source.generation != frame.generation() || source.stream_id != frame.stream_id())
		throw InvalidInput("coverage stream generation mismatch");
	if (!causality::valid(event))
		block(source, "coverage_invalid_event");
	if (event.has_execution_scope()) {
		const auto& scope = event.execution_scope();
		if (scope.host_tgid() != owner.pid ||
		    std::to_string(scope.process().generation()) != owner.process_generation)
			throw InvalidInput("coverage event process mismatch");
		if (!owner.process_scope.empty() &&
		    owner.process_scope != "pidns:" + std::to_string(scope.pid_namespace()))
			block(source, "coverage_process_namespace_mismatch");
	}
	bool observed = false;
	auto device = [&](const causality::v1::Identity& id) {
		if (id.kind() != "gpu" || !causality::stable(id)) {
			block(source, "coverage_unsupported_device");
			return;
		}
		if (id.scope() != event.host_id() || !same_gpu(id.opaque_id(), owner.device) ||
		    id.generation() != owner.generation)
			throw InvalidInput("coverage device owner mismatch");
		observed = true;
	};
	for (const auto& id : event.resources())
		if (id.kind() == "gpu" || id.kind() == "gpu_partition")
			device(id);
	if (event.collective().has_device())
		device(event.collective().device());
	if (event.execution_scope().has_device())
		device(event.execution_scope().device());
	if (event.execution_scope().has_physical_device())
		device(event.execution_scope().physical_device());
	if (observed && device_witness(event, authority_, !owner.process_scope.empty()))
		owner.device_observed = true;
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
	if (it == sources_.end()) {
		if (!owners_.empty())
			blockers_.insert("coverage_undeclared_source");
		return;
	}
	auto& s = it->second;
	if (rank != s.rank || event.provider() != s.provider)
		throw InvalidInput("coverage event source mismatch");
	if (frame.session_id() != s.session_id)
		block(s, "coverage_frame_session_mismatch");
	if (!owners_.empty())
		observe_owner(frame, event, s);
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
		if (s.generation)
			stream.set_generation(s.generation);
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
	if (!owners_.empty()) {
		*result.mutable_authority() = authority_;
		if ((!gaps.empty() && (gaps.size() != 1 || !gaps.contains(kUnverifiedDeviceProcess))) ||
		    !provenance.missing_ranks().empty())
			blockers_.insert("coverage_incomplete_input");
		for (const auto& [rank, owner] : owners_)
			if (!owner.device_observed)
				blockers_.insert("coverage_unobserved_device");
	}
	result.set_matched_streams(static_cast<uint32_t>(matches.size()));
	if (blockers_.empty()) {
		for (auto span : causality::common_coverage(matches)) {
			auto& interval = *result.add_intervals();
			interval.set_begin_ns(span.begin_ns);
			interval.set_end_ns(span.end_ns);
		}
		if (result.intervals().empty())
			blockers_.insert("coverage_empty_intersection");
		else if (!owners_.empty()) {
			verified_cut_ = std::ranges::any_of(result.intervals(), [&](const auto& interval) {
				return interval.begin_ns() <= authority_.begin_ns() &&
				       interval.end_ns() >= authority_.end_ns();
			});
			if (verified_cut_) {
				// Only the pinned cut is resolved. Parent archives retain their original gaps.
				gaps.erase(kUnverifiedDeviceProcess);
			} else {
				result.clear_intervals();
				blockers_.insert("coverage_cut_not_contiguous");
			}
		}
	}
	for (const auto& reason : blockers_) {
		result.add_blockers(reason);
		ledger.add_gaps(reason);
		gaps.insert(reason);
	}
}
}  // namespace etrace::toolkit
