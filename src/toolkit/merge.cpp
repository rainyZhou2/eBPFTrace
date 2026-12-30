#include "toolkit/merge.h"

#include <fcntl.h>
#include <google/protobuf/io/coded_stream.h>
#include <google/protobuf/wire_format_lite.h>
#include <algorithm>
#include <map>
#include <set>

#include "causality/manifest.h"
#include "causality/v1/shadow.pb.h"
#include "core/causality/facts.h"
#include "platform/digest.h"
#include "recorder/io.h"
#include "recorder/validate.h"
#include "toolkit/coverage_receipt.h"
#include "toolkit/merge_revision.h"
#include "toolkit/replay_service.h"
#include "toolkit/run_inventory.h"
#include "toolkit/window_builder.h"
#include "wire/wire.h"

namespace etrace::toolkit {
namespace {
namespace pb = recorder::pb;
namespace f = causality::v1;
using Gaps = std::set<std::string>;
using Host = std::pair<std::string, std::string>;

void device_binding(const f::Identity& id, const Member& expected, Gaps& gaps) {
	if (!causality::stable(id) || expected.device.empty()) {
		gaps.insert("unverified_device_binding");
		return;
	}
	if (id.scope() != expected.host_id || id.opaque_id() != expected.device ||
	    id.generation() != expected.generation)
		throw InvalidInput("device outside expected generation");
}

void check_group(const f::Event& event, const RunInventory& run, const Member& member, Gaps& gaps) {
	if (event.has_collective()) {
		const auto& c = event.collective();
		if (c.group_uuid() != run.group_uuid || std::to_string(c.membership_epoch()) != run.membership_epoch ||
		    (c.rank_space() == f::RANK_GLOBAL && c.rank() != member.rank))
			throw InvalidInput("collective outside expected membership");
		if (c.rank_space() != f::RANK_GLOBAL)
			gaps.insert("unverified_local_rank");
	}
	if (!event.has_group_membership())
		return;
	const auto& group = event.group_membership();
	if (group.group_uuid() != run.group_uuid || std::to_string(group.epoch()) != run.membership_epoch ||
	    group.count() != run.expected.size())
		throw InvalidInput("unexpected membership epoch or size");
	for (const auto& binding : group.mappings()) {
		if (!run.expected.contains(binding.global_rank()))
			throw InvalidInput("unknown global rank");
		auto it = run.inputs.find(binding.global_rank());
		if (it == run.inputs.end())
			continue;
		const auto& expected = it->second;
		if (binding.process().scope() != expected.host_id ||
		    (!expected.process_generation.empty() &&
		     std::to_string(binding.process().generation()) != expected.process_generation))
			throw InvalidInput("membership process mismatch");
		device_binding(binding.device(), expected, gaps);
	}
}

// Keep the original wire bytes for duplicate checks. Parsing then reserializing can hide a conflicting field.
std::string event_digest(google::protobuf::io::CodedInputStream& input, std::string_view bytes) {
	while (auto tag = input.ReadTag()) {
		if (tag == ((f::FactBatch::kEventsFieldNumber << 3) | 2)) {
			int length = 0;
			if (!input.ReadVarintSizeAsInt(&length))
				break;
			const auto start = input.CurrentPosition();
			if (!input.Skip(length))
				break;
			return sha256_hex(bytes.substr(start, length));
		}
		if (!google::protobuf::internal::WireFormatLite::SkipField(&input, tag))
			break;
	}
	throw InvalidInput("invalid fact batch event encoding");
}

struct MemberEvidence {
	ClockSamples clocks;
	std::vector<f::FactBatch> batches;
	bool comparable = true;
	bool device = false;
	bool observed = false;
};

struct Owner {
	std::string host, boot, process, provider;
	uint32_t pid;
	bool operator==(const Owner&) const = default;
};

struct Candidate {
	uint64_t duration = 0;
	f::WindowInput input;
	explicit Candidate(f::WindowInput window) : input(std::move(window)) {
		for (const auto& event : input.events())
			if (causality::key(event.id()) == causality::key(input.target()) && causality::end(event)) {
				duration = causality::elapsed(event.stamp(), *causality::end(event)).value_or(0);
				break;
			}
	}
	bool operator<(const Candidate& other) const {
		return duration == other.duration
		               ? causality::key(input.target()) < causality::key(other.input.target())
		               : duration > other.duration;
	}
};

struct MergeState {
	std::optional<CoverageReceipt> receipt;
	pb::RunInventory inventory;
	pb::MergeProvenance provenance;
	Gaps gaps;
	std::set<std::string> archives;
	std::map<std::string, std::string> boots;
	std::map<std::string, Owner> owners;
	std::map<std::pair<std::string, uint64_t>, std::string> events;
	std::map<Host, std::vector<f::FactBatch>> groups;
	std::map<std::tuple<pb::FrameKind, std::string, std::string, std::string>, std::string> profiles;
	size_t remaining = 128 << 20;
	size_t metadata_remaining = 8 << 20;
	std::optional<std::string> policy;
	std::optional<std::string> solver;

	bool profile(const pb::FrameEntry& frame, std::string_view bytes, const pb::CaptureMetadata& meta) {
		v1::Batch batch;
		if (frame.kind() == pb::OPEN_WAIT_SNAPSHOT) {
			pb::OpenWaitSnapshot snapshot;
			recorder::validation::parse(snapshot, bytes);
			recorder::validation::parse(batch, snapshot.batch());
		} else
			recorder::validation::parse(batch, bytes);
		if (batch.resource().node() != meta.host_id() || batch.resource().agent_id().size() > 256 ||
		    batch.id().size() > 1024)
			throw InvalidInput("profile outside source binding");
		wire::from_proto(batch);
		auto key = std::make_tuple(frame.kind(), meta.host_id(), batch.resource().agent_id(), batch.id());
		auto [prior, inserted] = profiles.emplace(std::move(key), frame.sha256());
		if (!inserted) {
			if (prior->second != frame.sha256())
				throw InvalidInput("conflicting_profile_ids");
			provenance.set_duplicates(provenance.duplicates() + 1);
		}
		return inserted;
	}

	void source_window(pb::FrameKind kind, std::string_view bytes) {
		f::ImpactReplay replay;
		if (kind == pb::WINDOW_INPUT)
			recorder::validation::parse(*replay.mutable_window(), bytes);
		else
			recorder::validation::parse(replay, bytes);
		const auto& window = replay.window();
		if (!causality::verify_manifest(window))
			throw InvalidInput("invalid source window manifest");
		if (solver && *solver != window.manifest().policy_digest())
			gaps.insert("mixed_solver_policy");
		solver = window.manifest().policy_digest();
	}

	pb::CoverageLedger observed_coverage(const causality::SolveBudget& budget) {
		pb::CoverageLedger ledger;
		pb::StreamCoverage* stream = nullptr;
		size_t remaining_bytes = 8 << 20;
		for (const auto& [id, _] : events) {
			checkpoint(budget);
			if (!stream || stream->stream_id() != id.first) {
				const auto bytes = id.first.size() + 96;
				if (bytes > remaining_bytes)
					throw Limit("merge source ledger exceeds budget");
				remaining_bytes -= bytes;
				stream = ledger.add_streams();
				stream->set_stream_id(id.first);
				stream->set_first_seq(id.second);
				stream->set_termination("observed_only");
			} else if (id.second - stream->last_seq() != 1) {
				stream->set_termination("sequence_gap");
				gaps.insert("source_sequence_gap");
			}
			stream->set_last_seq(id.second);
		}
		if (receipt)
			receipt->finish(ledger, provenance, gaps);
		if (!receipt || !receipt->verified_cut())
			ledger.add_gaps("unverified_common_watermark");
		return ledger;
	}

	void facts(const RunInventory& run, const Member& member, const pb::CaptureMetadata& meta,
	           const pb::FrameEntry& frame, std::string_view bytes, MemberEvidence& evidence,
	           const causality::SolveBudget& budget) {
		if (bytes.size() > remaining)
			throw Limit("merge fact budget exhausted");
		remaining -= bytes.size();
		f::FactBatch incoming;
		recorder::validation::parse(incoming, bytes);
		google::protobuf::io::CodedInputStream input(reinterpret_cast<const uint8_t*>(bytes.data()),
		                                             static_cast<int>(bytes.size()));
		auto& batch = evidence.batches.emplace_back();
		batch.set_batch_id(incoming.batch_id());
		for (auto& event : *incoming.mutable_events()) {
			checkpoint(budget);
			evidence.observed = true;
			const auto& scope = event.execution_scope();
			if (event.host_id() != meta.host_id() || event.job_id() != meta.job_id() ||
			    !causality::valid(event.id()) || event.provider().empty() ||
			    event.provider().size() > 128 ||
			    (event.has_execution_scope() &&
			     (scope.host_boot_id() != meta.boot_id() || !causality::valid(event) ||
			      (meta.target_pid() && scope.host_tgid() == meta.target_pid() &&
			       std::to_string(scope.process().generation()) != meta.process_generation()))))
				throw InvalidInput("event outside source binding");
			if (receipt)
				receipt->observe(member.rank, frame, event, evidence.clocks);
			check_group(event, run, member, gaps);
			for (const auto& resource : event.resources()) {
				if (resource.kind() == "gpu") {
					device_binding(resource, member, gaps);
					evidence.device |= causality::stable(resource);
				}
			}
			if (event.collective().has_device() && event.collective().device().kind() == "gpu") {
				device_binding(event.collective().device(), member, gaps);
				evidence.device |= causality::stable(event.collective().device());
			}
			evidence.comparable &= evidence.clocks.covers(event.stamp(), gaps);
			if (const auto* end = causality::end(event)) {
				evidence.comparable &= evidence.clocks.covers(*end, gaps);
				if (event.stamp().calibration_epoch() != end->calibration_epoch()) {
					evidence.comparable = false;
					gaps.insert("clock_epoch_mismatch");
				}
			}
			Owner owner{meta.host_id(), meta.boot_id(), meta.process_generation(), event.provider(),
			            meta.target_pid()};
			auto& id = event.id();
			auto [binding, new_source] = owners.emplace(id.source_instance(), owner);
			if (!new_source && binding->second != owner)
				throw InvalidInput("conflicting_source_generation");
			auto digest = event_digest(input, bytes);
			auto [it, added] = events.emplace(std::pair{id.source_instance(), id.sequence()}, digest);
			if (!added) {
				if (it->second != digest)
					throw InvalidInput("conflicting_event_ids");
				provenance.set_duplicates(provenance.duplicates() + 1);
			} else {
				if (events.size() > 200000)
					throw Limit("merge index limit");
				event.Swap(batch.add_events());
			}
		}
	}
	void read(const RunInventory& run, const Member& member, const recorder::ArchiveReader& reader,
	          recorder::ArchiveWriter& writer, const causality::SolveBudget& budget) {
		const auto& m = reader.metadata();
		const auto size = m.ByteSizeLong();
		if (size > metadata_remaining)
			throw Limit("merge metadata budget exhausted");
		metadata_remaining -= size;
		if (m.tenant() != run.tenant || m.job_id() != run.job_id || m.run_id() != run.run_id ||
		    m.boot_id().size() > 256 || m.process_generation().size() > 256 || m.host_id() != member.host_id ||
		    (m.has_rank() && m.rank() != member.rank) ||
		    (!member.boot_id.empty() && member.boot_id != m.boot_id()) ||
		    (!member.process_generation.empty() && member.process_generation != m.process_generation()) ||
		    (!member.archive_digest.empty() && member.archive_digest != reader.id()) ||
		    (!m.inventory_digest().empty() && m.inventory_digest() != run.digest))
			throw InvalidInput("archive and expected member disagree");
		if (!archives.insert(reader.id()).second)
			throw InvalidInput("archive cannot represent multiple ranks");
		auto [boot, first] = boots.emplace(m.host_id(), m.boot_id());
		if (!first && boot->second != m.boot_id())
			throw InvalidInput("conflicting host boot generations");
		if (!reader.unknown_kinds().empty())
			gaps.insert("unknown_optional_frames");
		if (!m.has_rank() || m.inventory_digest().empty() || m.process_generation().empty())
			gaps.insert("unverified_membership");
		if (m.interrupted())
			gaps.insert("capture_interrupted");
		if (!m.missing_sources().empty())
			gaps.insert("missing_source");
		gaps.insert(m.gaps().begin(), m.gaps().end());
		if (policy && *policy != m.effective_policy())
			gaps.insert("mixed_capture_policy");
		policy = m.effective_policy();
		auto& entry = *inventory.add_members();
		entry.set_rank(member.rank);
		entry.set_host_id(m.host_id());
		entry.set_boot_id(m.boot_id());
		entry.set_process_generation(m.process_generation());
		entry.set_device(member.device);
		if (!member.device.empty())
			entry.set_generation(std::to_string(member.generation));
		entry.set_archive_digest(reader.id());
		entry.set_authorization_ref(member.authorization_ref);
		provenance.add_parent_digests(reader.id());
		writer.metadata().add_parent_digests(reader.id());
		MemberEvidence evidence;
		for (const auto& frame : reader.index().frames()) {
			checkpoint(budget);
			if (frame.kind() == pb::CLOCK_EVIDENCE)
				evidence.clocks.add(reader.read(frame.ordinal()), m);
		}
		evidence.clocks.seal();
		if (receipt)
			receipt->bind(member, reader, evidence.clocks);
		for (const auto& frame : reader.index().frames()) {
			checkpoint(budget);
			if (frame.kind() == pb::CAPTURE_METADATA || frame.kind() == pb::DIAGNOSIS ||
			    frame.kind() == pb::EXPLANATION_INDEX || frame.kind() == pb::REPLAY_RECEIPT)
				continue;
			if (frame.kind() == pb::RUN_INVENTORY || frame.kind() == pb::MERGE_PROVENANCE)
				throw InvalidInput("nested merge is not supported");
			auto bytes = reader.read(frame.ordinal());
			if (frame.kind() == pb::WINDOW_INPUT || frame.kind() == pb::IMPACT_REPLAY) {
				source_window(frame.kind(), bytes);
				continue;
			}
			if ((frame.kind() == pb::BATCH || frame.kind() == pb::OPEN_WAIT_SNAPSHOT) &&
			    !profile(frame, bytes, m))
				continue;
			if (frame.kind() == pb::FACT_BATCH)
				facts(run, member, m, frame, bytes, evidence, budget);
			writer.append(frame, bytes);
		}
		if (member.device.empty())
			gaps.insert("missing_device_binding");
		else if (!evidence.device)
			gaps.insert("unverified_device_binding");
		if (!evidence.observed)
			gaps.insert("missing_raw_facts");
		else {
			const Host host = evidence.comparable ? Host{} : Host{m.host_id(), m.boot_id()};
			auto& group = groups[host];
			for (auto& batch : evidence.batches)
				group.push_back(std::move(batch));
		}
	}

	std::vector<Candidate> windows(const RunInventory& run, const causality::SolveBudget& budget) {
		if (groups.size() > 1)
			gaps.insert("isolated_clock_domains");
		std::vector<Candidate> output;
		for (const auto& [_, batches] : groups) {
			auto local = build_windows(batches, run.tenant, run.job_id, {}, true, budget);
			for (auto& item : local)
				output.emplace_back(std::move(item));
			std::sort(output.begin(), output.end());
			if (output.size() > 3) {
				gaps.insert("window_selection_limit");
				output.erase(output.begin() + 3, output.end());
			}
		}
		return output;
	}
};
}  // namespace

report::Json merge(const std::filesystem::path& manifest, const std::filesystem::path& out,
                   const causality::SolveBudget& budget, const ReceiptInput& receipt, const PreviousMerge& previous) {
	const auto run = read_inventory(manifest);
	MergeState state;
	if (receipt.file.empty() != receipt.sha256.empty())
		throw InvalidInput("supply both coverage receipt and SHA-256");
	if (!receipt.file.empty())
		state.receipt.emplace(receipt.file, receipt.sha256, run);
	auto& inventory = state.inventory;
	inventory.set_tenant(run.tenant);
	inventory.set_job_id(run.job_id);
	inventory.set_run_id(run.run_id);
	inventory.set_group_uuid(run.group_uuid);
	inventory.set_membership_epoch(run.membership_epoch);
	inventory.set_inventory_digest(run.digest);
	pb::CaptureMetadata meta;
	meta.set_job_id(run.job_id);
	meta.set_run_id(run.run_id);
	meta.set_tenant(run.tenant);
	meta.set_inventory_digest(run.digest);
	meta.set_host_id("merged");
	meta.set_boot_id("offline");
	meta.set_session_id(run.digest);
	meta.set_scope("derived");
	recorder::ArchiveWriter writer(out, meta, {}, [&](uint64_t) { checkpoint(budget); });
	for (auto rank : run.expected) {
		checkpoint(budget);
		inventory.add_expected_ranks(rank);
		auto it = run.inputs.find(rank);
		if (it == run.inputs.end()) {
			state.provenance.add_missing_ranks(rank);
			continue;
		}
		auto path = manifest.parent_path() / it->second.file;
		auto dir = recorder::io::parent(path);
		int fd = ::openat(dir.get(), path.filename().c_str(), O_RDONLY | O_CLOEXEC | O_NONBLOCK | O_NOFOLLOW);
		if (fd < 0 && errno == ENOENT) {
			state.provenance.add_missing_ranks(rank);
			continue;
		}
		if (fd < 0 && errno == ELOOP)
			throw InvalidInput("symlink in inventory");
		recorder::io::File input(fd);
		recorder::ArchiveReader reader(input.get(), [&] { checkpoint(budget); });
		state.read(run, it->second, reader, writer, budget);
	}
	if (inventory.members().empty())
		throw InvalidInput("no input archives");
	if (!state.provenance.missing_ranks().empty())
		state.gaps.insert("missing_ranks");
	state.provenance.set_cutoff_ns(std::chrono::duration_cast<std::chrono::nanoseconds>(
	                                       std::chrono::system_clock::now().time_since_epoch())
	                                       .count());
	const auto windows = state.windows(run, budget);
	const auto coverage = state.observed_coverage(budget);
	const bool verified_cut = state.receipt && state.receipt->verified_cut();
	if (!verified_cut) {
		state.gaps.insert("unverified_common_watermark");
		state.gaps.insert("external_authority_required");
	} else {
		state.gaps.insert("portable_reverification_required");
	}
	bind_revision(previous, budget, inventory, state.receipt ? &*state.receipt : nullptr, state.provenance,
	              writer.metadata());
	for (const auto& gap : state.gaps) {
		writer.metadata().add_gaps(gap);
		state.provenance.add_gaps(gap);
	}
	writer.append(pb::RUN_INVENTORY, inventory.SerializeAsString(), run.digest);
	writer.append(pb::MERGE_PROVENANCE, state.provenance.SerializeAsString(), run.digest);
	writer.append(pb::COVERAGE_LEDGER, coverage.SerializeAsString(), run.digest, "observed_sequences");
	for (auto& w : windows) {
		auto encoded = w.input.SerializeAsString();
		writer.append(pb::WINDOW_INPUT, encoded, sha256_hex(encoded), "window");
	}
	checkpoint(budget);
	return {{"schema", "etrace.merge/v1"},
	        {"archive_id", writer.finish()},
	        {"authority_checked_at_merge", verified_cut},
	        {"status", "PARTIAL"},
	        {"run_id", run.run_id},
	        {"members", inventory.members_size()},
	        {"provenance", report::Json::parse(proto_json(state.provenance))}};
}
}  // namespace etrace::toolkit
