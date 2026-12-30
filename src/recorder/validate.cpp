#include "recorder/validate.h"

#include <algorithm>

#include <google/protobuf/io/coded_stream.h>
#include <google/protobuf/wire_format_lite.h>

#include "causality/v1/service.pb.h"
#include "causality/v1/shadow.pb.h"
#include "etrace/v1/ingest.pb.h"
#include "platform/hex.h"
#include "platform/protobuf_limits.h"

namespace etrace::recorder::validation {
void check(bool condition, const char* message) {
	if (!condition)
		throw InvalidArchive(message);
}
void limit(bool condition, const char* message) {
	if (!condition)
		throw ArchiveLimit(message);
}
namespace {
namespace proto = google::protobuf;
using CodedInput = proto::io::CodedInputStream;
struct Budget {
	size_t messages = 0;
	size_t events = 0;
	size_t fields = 0;
};

// Count length-delimited submessages before protobuf allocates repeated objects.
void scan(CodedInput& input, const proto::Descriptor* type, int depth, Budget& budget, const ReaderLimits& limits) {
	limit(depth <= protobuf_limits::depth && ++budget.messages <= protobuf_limits::messages,
	      "message nesting or count exceeded");
	while (input.BytesUntilLimit() > 0) {
		limit(++budget.fields <= protobuf_limits::fields, "too many protobuf fields");
		const auto tag = input.ReadTag();
		check((tag >> 3) != 0, "invalid protobuf tag");
		if ((tag & 7) != 2) {
			check((tag & 7) != 3 && (tag & 7) != 4 &&
			              proto::internal::WireFormatLite::SkipField(&input, tag),
			      "invalid protobuf wire type");
			continue;
		}
		int length = 0;
		check(input.ReadVarintSizeAsInt(&length) && length <= input.BytesUntilLimit(),
		      "invalid protobuf length");
		const auto* field = type->FindFieldByNumber(static_cast<int>(tag >> 3));
		if (field && field->type() == proto::FieldDescriptor::TYPE_MESSAGE) {
			auto* nested = field->message_type();
			if (nested == causality::v1::Event::descriptor() || nested == v1::OffCPUEvent::descriptor() ||
			    nested == v1::OffCPUSample::descriptor())
				limit(++budget.events <= limits.events, "event budget exceeded");
			if (nested == pb::FrameEntry::descriptor())
				limit(++budget.events <= limits.frames, "too many frames");
			auto previous = input.PushLimit(length);
			scan(input, nested, depth + 1, budget, limits);
			input.PopLimit(previous);
		} else {
			if (field && field->type() == proto::FieldDescriptor::TYPE_STRING)
				limit(length <= 65536, "protobuf string too large");
			check(input.Skip(length), "invalid protobuf field");
		}
	}
}
bool named(const std::string& value) {
	return !value.empty() && value.size() <= 1024 && value.find('\0') == std::string::npos;
}

template <class T>
T decode(std::string_view bytes, const ReaderLimits& limits) {
	T message;
	parse(message, bytes, limits);
	return message;
}

void events(const auto& list, const pb::CaptureMetadata& meta) {
	for (const auto& event : list)
		check(event.job_id().empty() || event.job_id() == meta.job_id(), "event outside capture scope");
}
void window(const causality::v1::WindowInput& input, const pb::CaptureMetadata& meta) {
	check(input.has_manifest() && input.has_solver_policy(), "unsealed archive window");
	check(input.tenant() == meta.tenant() && input.job_id() == meta.job_id(), "window outside capture scope");
	events(input.events(), meta);
	events(input.sequence_context(), meta);
	events(input.lifecycle_context(), meta);
}
}  // namespace

void parse(proto::Message& into, std::string_view bytes, const ReaderLimits& limits) {
	limit(bytes.size() <= (32 << 20), "message too large");
	auto* raw = reinterpret_cast<const uint8_t*>(bytes.data());
	CodedInput preflight(raw, static_cast<int>(bytes.size()));
	auto bound = preflight.PushLimit(static_cast<int>(bytes.size()));
	Budget budget;
	scan(preflight, into.GetDescriptor(), 0, budget, limits);
	preflight.PopLimit(bound);
	CodedInput input(raw, static_cast<int>(bytes.size()));
	input.SetRecursionLimit(protobuf_limits::depth);
	input.SetTotalBytesLimit(static_cast<int>(bytes.size()));
	check(into.ParseFromCodedStream(&input) && input.ConsumedEntireMessage(), "invalid protobuf payload");
}

void metadata(const pb::CaptureMetadata& m) {
	check(is_lower_hex(m.archive_uuid(), 32) && named(m.tenant()) && named(m.job_id()) && named(m.run_id()) &&
	              named(m.session_id()) && named(m.host_id()) && named(m.boot_id()),
	      "incomplete capture identity");
	for (const auto& digest : m.parent_digests())
		check(is_lower_hex(digest, 64), "invalid parent digest");
	check(m.inventory_digest().empty() || is_lower_hex(m.inventory_digest(), 64), "invalid inventory digest");
	for (const auto& source : m.expected_sources())
		check(named(source), "invalid capture source");
}

void frame(const pb::FrameEntry& entry, uint64_t length, const ReaderLimits& limits) {
	auto kind = entry.kind();
	bool replay = kind == pb::WINDOW_INPUT || kind == pb::IMPACT_REPLAY;
	limit(length <= (replay ? limits.window_bytes : limits.frame_bytes), "frame too large");
	check(kind > 0 && kind <= UINT16_MAX && kind != pb::ARCHIVE_INDEX, "invalid frame kind");
	check(pb::FrameKind_IsValid(kind) || !entry.required(), "unknown required frame");
	check(named(entry.batch_or_object_id()) && named(entry.stream_id()) && entry.generation() != 0,
	      "invalid frame identity");
	check(entry.received_begin_ns() <= entry.received_end_ns() && entry.event_begin_ns() <= entry.event_end_ns() &&
	              entry.first_seq() <= entry.last_seq(),
	      "invalid frame range");
}

void payload(const pb::FrameEntry& entry, std::string_view bytes, const pb::CaptureMetadata& meta,
             const ReaderLimits& limits, const pb::ArchiveIndex* index, pb::FrameEntry* timing) {
	if (timing) {
		timing->clear_event_begin_ns();
		timing->clear_event_end_ns();
	}
	auto observe = [&](int64_t begin, int64_t end) {
		if (!timing || begin <= 0 || begin > end)
			return;
		if (!timing->event_begin_ns() || begin < timing->event_begin_ns())
			timing->set_event_begin_ns(begin);
		timing->set_event_end_ns(std::max(end, timing->event_end_ns()));
	};
	switch (entry.kind()) {
		case pb::BATCH: {
			auto batch = decode<v1::Batch>(bytes, limits);
			check(batch.id() == entry.batch_or_object_id(), "profile batch ID mismatch");
			observe(batch.window_start_unix_nano(), batch.window_end_unix_nano());
			check(batch.evidence_job().empty() || batch.evidence_job() == meta.job_id(),
			      "batch outside capture scope");
			break;
		}
		case pb::FACT_BATCH: {
			auto batch = decode<causality::v1::FactBatch>(bytes, limits);
			check(batch.batch_id() == entry.batch_or_object_id(), "fact batch ID mismatch");
			events(batch.events(), meta);
			if (timing) {
				for (const auto& event : batch.events()) {
					const auto& stamp = event.has_wait()          ? event.wait().end()
					                    : event.has_observation() ? event.observation().end()
					                                              : event.stamp();
					if (stamp.has_normalized_ns())
						observe(stamp.normalized_ns(), stamp.normalized_ns());
				}
			}
			break;
		}
		case pb::WINDOW_INPUT:
			window(decode<causality::v1::WindowInput>(bytes, limits), meta);
			break;
		case pb::IMPACT_REPLAY: {
			auto replay = decode<causality::v1::ImpactReplay>(bytes, limits);
			check(replay.has_filter(), "missing impact filter");
			window(replay.window(), meta);
			break;
		}
		case pb::OPEN_WAIT_SNAPSHOT: {
			auto snapshot = decode<pb::OpenWaitSnapshot>(bytes, limits);
			check(snapshot.open_wait() && !snapshot.batch().empty(), "invalid open wait");
			auto batch = decode<v1::Batch>(snapshot.batch(), limits);
			check(batch.evidence_job().empty() || batch.evidence_job() == meta.job_id(),
			      "open wait outside capture scope");
			break;
		}
		case pb::CLOCK_EVIDENCE:
			decode<pb::ClockEvidence>(bytes, limits);
			break;
		case pb::COVERAGE_LEDGER:
			decode<pb::CoverageLedger>(bytes, limits);
			break;
		case pb::PLAN_JOURNAL: {
			auto plan = decode<pb::PlanJournal>(bytes, limits);
			if (!plan.outcome().empty()) {
				auto outcome = decode<causality::v1::PlanOutcome>(plan.outcome(), limits);
				observe(outcome.observed_ns(), outcome.observed_ns());
				check(outcome.job_id() == meta.job_id() && outcome.plan_id() == plan.plan_id(),
				      "plan receipt mismatch");
			}
			break;
		}
		case pb::SYMBOL_TABLE:
			decode<pb::SymbolTable>(bytes, limits);
			break;
		case pb::DIAGNOSIS: {
			auto diagnosis = decode<causality::v1::Diagnosis>(bytes, limits);
			check(diagnosis.tenant() == meta.tenant() && diagnosis.job_id() == meta.job_id(),
			      "diagnosis outside capture scope");
			break;
		}
		case pb::EXPLANATION_INDEX: {
			auto explanation = decode<pb::ExplanationIndex>(bytes, limits);
			check(index && !entry.required() &&
			              std::ranges::find(meta.window_ids(), explanation.window_id()) !=
			                      meta.window_ids().end(),
			      "invalid explanation window");
			for (const auto& ref : explanation.references()) {
				check(ref.frame_ordinal() &&
				              ref.frame_ordinal() <= static_cast<uint64_t>(index->frames_size()),
				      "invalid explanation frame ordinal");
				const auto& frame = index->frames(static_cast<int>(ref.frame_ordinal() - 1));
				check((frame.kind() == pb::BATCH || frame.kind() == pb::FACT_BATCH) &&
				              frame.offset() == ref.frame_offset() &&
				              frame.batch_or_object_id() == ref.batch_id(),
				      "invalid explanation frame reference");
			}
			break;
		}
		case pb::REPLAY_RECEIPT: {
			auto receipt = decode<pb::ReplayReceipt>(bytes, limits);
			check(!entry.required() && named(receipt.algorithm_build()) && named(receipt.view_version()) &&
			              named(receipt.solve_status()) && is_lower_hex(receipt.policy_digest(), 64) &&
			              is_lower_hex(receipt.normalized_result_digest(), 64) &&
			              std::ranges::find(meta.window_ids(), receipt.window_id()) !=
			                      meta.window_ids().end(),
			      "invalid replay receipt");
			break;
		}
		case pb::RUN_INVENTORY: {
			auto run = decode<pb::RunInventory>(bytes, limits);
			check(run.tenant() == meta.tenant() && run.job_id() == meta.job_id() &&
			              run.run_id() == meta.run_id() &&
			              run.inventory_digest() == meta.inventory_digest(),
			      "inventory mismatch");
			break;
		}
		case pb::MERGE_PROVENANCE: {
			auto merge = decode<pb::MergeProvenance>(bytes, limits);
			check(std::ranges::equal(merge.parent_digests(), meta.parent_digests()),
			      "merge parent mismatch");
			check(merge.revision() == meta.revision() &&
			              (merge.revision() < 2
			                       ? merge.previous_archive_id().empty() && merge.revised_ranks().empty() &&
			                                 !merge.receipt_changed()
			                       : is_lower_hex(merge.previous_archive_id(), 64) &&
			                                 std::ranges::count(merge.parent_digests(),
			                                                    merge.previous_archive_id()) == 1 &&
			                                 (merge.receipt_changed() || !merge.revised_ranks().empty())),
			      "invalid merge revision");
			for (int i = 1; i < merge.revised_ranks_size(); ++i)
				check(merge.revised_ranks(i - 1) < merge.revised_ranks(i), "unordered revised ranks");
			if (merge.has_coverage()) {
				const auto& c = merge.coverage();
				check(is_lower_hex(c.receipt_sha256(), 64) && named(c.observer()) &&
				              c.received_cutoff_ns() > 0 &&
				              c.received_cutoff_ns() <= merge.cutoff_ns() &&
				              c.scope() == "declared_streams_only" && c.required_streams() &&
				              c.required_streams() <= 8192 &&
				              c.matched_streams() <= c.required_streams() &&
				              c.intervals_size() <= 8193 &&
				              (c.intervals().empty()
				                       ? !c.blockers().empty()
				                       : c.blockers().empty() &&
				                                 c.required_streams() == c.matched_streams()),
				      "invalid merge coverage");
				int64_t prior = 0;
				for (const auto& interval : c.intervals()) {
					check(interval.begin_ns() > prior && interval.begin_ns() < interval.end_ns() &&
					              interval.end_ns() <= c.received_cutoff_ns(),
					      "invalid common interval");
					prior = interval.end_ns();
				}
				if (c.has_authority()) {
					const auto& cut = c.authority();
					check(named(cut.membership_ref()) && named(cut.ownership_ref()) &&
					              cut.begin_ns() > 0 && cut.begin_ns() < cut.end_ns() &&
					              cut.end_ns() <= c.received_cutoff_ns() && cut.members() &&
					              cut.members() <= 8192,
					      "invalid external authority cut");
					if (c.blockers().empty())
						check(merge.missing_ranks().empty() &&
						              cut.members() <= c.matched_streams() &&
						              std::ranges::any_of(
						                      c.intervals(),
						                      [&](const auto& interval) {
							                      return interval.begin_ns() <=
							                                     cut.begin_ns() &&
							                             interval.end_ns() >= cut.end_ns();
						                      }),
						      "authority cut outside common coverage");
				}
			}
			break;
		}
		default:
			break;
	}
}
}  // namespace etrace::recorder::validation
