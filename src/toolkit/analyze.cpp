#include "toolkit/analyze.h"

#include <algorithm>
#include "causality/manifest.h"
#include "core/causality/facts.h"
#include "platform/digest.h"
#include "recorder/validate.h"
#include "toolkit/window_builder.h"

namespace etrace::toolkit {
namespace {
namespace pb = recorder::pb;
namespace f = causality::v1;
using causality::SolveBudget;
using report::Json;

std::vector<f::FactBatch> read_facts(const recorder::ArchiveReader& reader, const SolveBudget& budget) {
	std::vector<f::FactBatch> batches;
	size_t remaining = 128 << 20, events = 200000;
	for (const auto& frame : reader.index().frames()) {
		checkpoint(budget);
		if (frame.kind() != pb::FACT_BATCH)
			continue;
		if (frame.raw_len() > remaining)
			throw Limit("derive byte budget exhausted");
		remaining -= frame.raw_len();
		auto& b = batches.emplace_back();
		recorder::validation::parse(b, reader.read(frame.ordinal()));
		if (static_cast<size_t>(b.events_size()) > events)
			throw Limit("derive event budget exhausted");
		events -= b.events_size();
	}
	return batches;
}

std::vector<f::WindowInput> derive(const recorder::ArchiveReader& reader, const Request& req) {
	if (req.window || (req.target && (req.impact || !causality::valid(*req.target))))
		throw InvalidInput("select a single derived target");
	const auto& m = reader.metadata();
	const bool isolated = std::ranges::find(m.gaps(), "isolated_clock_domains") != m.gaps().end();
	if (isolated && !req.target)
		throw Unsupported(
		        "clock domains cannot be combined; select a sealed window or derive from a single host");
	auto batches = read_facts(reader, req.budget);
	f::EventId id = req.target.value_or(f::EventId{});
	if (isolated) {
		std::string host;
		for (const auto& batch : batches) {
			checkpoint(req.budget);
			for (const auto& event : batch.events()) {
				if (causality::key(event.id()) != causality::key(id))
					continue;
				if (event.host_id().empty() || (!host.empty() && host != event.host_id()))
					throw InvalidInput("ambiguous clock domain for target");
				host = event.host_id();
			}
		}
		if (host.empty())
			throw InvalidInput("unknown target");
		std::erase_if(batches, [&](const auto& batch) {
			checkpoint(req.budget);
			if (batch.events().empty())
				return true;
			const auto& origin = batch.events(0).host_id();
			if (std::ranges::any_of(batch.events(),
			                        [&](const auto& event) { return event.host_id() != origin; }))
				throw InvalidInput("mixed hosts in isolated batch");
			return origin != host;
		});
	}
	if (req.impact) {
		if (!causality::stable(req.impact->resource()))
			throw InvalidInput("unstable impact resource");
		for (auto& b : batches)
			for (auto& e : b.events())
				if (causality::valid(e) &&
				    (!causality::valid(id) || causality::key(e.id()) < causality::key(id)))
					id = e.id();
		if (!causality::valid(id))
			throw InvalidInput("missing impact facts");
	}
	return build_windows(batches, m.tenant(), m.job_id(), id,
	                     m.gaps_size() || m.interrupted() || m.missing_sources_size(), req.budget);
}
}  // namespace

std::string encode(const Json& result, const SolveBudget& budget) {
	checkpoint(budget);
	auto bytes = result.dump();
	checkpoint(budget);
	if (bytes.size() > budget.max_result_bytes)
		throw Limit("result exceeds byte limit");
	return bytes;
}

Json inspect(const recorder::ArchiveReader& reader) {
	Json counts = Json::object();
	for (auto& frame : reader.index().frames()) {
		if (frame.kind() == pb::WINDOW_INPUT || frame.kind() == pb::IMPACT_REPLAY) {
			f::ImpactReplay envelope;
			auto bytes = reader.read(frame.ordinal());
			if (frame.kind() == pb::WINDOW_INPUT)
				recorder::validation::parse(*envelope.mutable_window(), bytes);
			else
				recorder::validation::parse(envelope, bytes);
			if (!envelope.window().has_manifest() || !causality::verify_manifest(envelope.window()))
				throw InvalidInput("invalid window manifest");
		}
		auto name = pb::FrameKind_Name(frame.kind());
		if (name.empty())
			name = "unknown";
		counts[name] =
		        std::to_string(counts.contains(name) ? std::stoull(counts[name].get<std::string>()) + 1 : 1);
	}
	const auto& meta = reader.metadata();
	const bool partial = meta.interrupted() || meta.gaps_size() || meta.missing_sources_size() ||
	                     !reader.unknown_kinds().empty();
	return {{"schema", "etrace.inspect/v1"},
	        {"status", partial ? "PARTIAL" : "COMPLETE"},
	        {"archive_id", reader.id()},
	        {"verified", true},
	        {"provenance_verified", false},
	        {"metadata", Json::parse(proto_json(reader.metadata()))},
	        {"unknown_kinds", reader.unknown_kinds()},
	        {"frames", std::move(counts)}};
}

Json analyze_window(std::string_view data, bool impact, const SolveBudget& budget) {
	checkpoint(budget);
	if (data.size() > budget.max_input_bytes)
		throw Limit("window too large");
	f::ImpactReplay envelope;
	if (impact)
		recorder::validation::parse(envelope, data);
	else
		recorder::validation::parse(*envelope.mutable_window(), data);
	const auto& window = envelope.window();
	auto d = replay(window, {budget, impact ? &envelope.filter() : nullptr});
	if (d.status() == "FAILED")
		throw InvalidInput("solver failed");
	if (d.ByteSizeLong() > budget.max_result_bytes)
		throw Limit("diagnosis too large");
	auto result = report::project(window, d, impact ? window.SerializeAsString() : data, impact, budget);
	if (impact)
		result["filter"] = Json::parse(proto_json(envelope.filter()));
	checkpoint(budget);
	return result;
}

Json analyze(const recorder::ArchiveReader& reader, const Request& req) {
	const auto& meta = reader.metadata();
	const auto& budget = req.budget;
	Json result = {{"schema", "etrace.result/v1"},
	               {"kind", "overview"},
	               {"status", "PARTIAL"},
	               {"tenant", meta.tenant()},
	               {"job_id", meta.job_id()},
	               {"run_id", meta.run_id()},
	               {"archive_id", reader.id()},
	               {"derived", req.derive},
	               {"source_trust", "unverified"},
	               {"provenance_verified", false},
	               {"windows", Json::array()},
	               {"claims", Json::array()},
	               {"observations", Json::array()},
	               {"missing_evidence", Json::array()},
	               {"next_actions", Json::array()},
	               {"metrics",
	                {{"thread_blocked_ns", nullptr},
	                 {"critical_path_delay_ns", nullptr},
	                 {"peer_partition_impact_ns", nullptr},
	                 {"peer_gpu_impact_ns", nullptr},
	                 {"recoverable_idle_ns", nullptr}}}};
	Json gaps = meta.gaps();
	for (const auto& source : meta.missing_sources())
		gaps.push_back("missing_source:" + source);
	if (meta.interrupted())
		gaps.push_back("interrupted");
	if (!reader.unknown_kinds().empty())
		gaps.push_back("unknown_optional_frames");
	auto& windows = result["windows"];
	size_t remaining = budget.max_result_bytes;
	auto add = [&](std::string_view bytes, bool impact) {
		auto row = analyze_window(bytes, impact, budget);
		auto size = encode(row, budget).size();
		if (size > remaining)
			throw Limit("combined result too large");
		remaining -= size;
		windows.push_back(std::move(row));
	};
	if (req.derive) {
		auto derived = derive(reader, req);
		for (auto& window : derived) {
			if (!req.impact)
				add(window.SerializeAsString(), false);
			else {
				f::ImpactReplay envelope;
				window.clear_target();
				auto cutoff = req.impact->input_cutoff_ns();
				if (cutoff && cutoff < window.end_ns())
					throw InvalidInput("impact cutoff precedes observations");
				if (!cutoff)
					cutoff = window.end_ns();
				window.set_input_cutoff_ns(cutoff);
				causality::seal_snapshot(window, cutoff);
				*envelope.mutable_filter() = *req.impact;
				envelope.mutable_filter()->set_input_cutoff_ns(cutoff);
				envelope.mutable_window()->Swap(&window);
				add(envelope.SerializeAsString(), true);
			}
		}
	} else {
		if (req.target || req.impact)
			throw InvalidInput("changing target requires --derive");
		uint32_t index = 0;
		for (const auto& frame : reader.index().frames()) {
			checkpoint(budget);
			if (frame.kind() != pb::WINDOW_INPUT && frame.kind() != pb::IMPACT_REPLAY)
				continue;
			if (req.window && *req.window != index++)
				continue;
			if (windows.size() >= 3) {
				gaps.push_back("window_selection_limit");
				break;
			}
			add(reader.read(frame.ordinal()), frame.kind() == pb::IMPACT_REPLAY);
		}
		if (req.window && windows.empty())
			throw InvalidInput("window index out of range");
	}
	report::attach_profiles(result, reader, budget);
	if (windows.empty()) {
		gaps.push_back("no_eligible_target");
		if (meta.profile_only())
			gaps.push_back("profile_only");
		result["next_actions"].push_back("collect_closed_waits");
	} else {
		for (const auto& [key, value] : windows.front().items())
			if (key != "diagnosis")
				result[key] = value;
		for (const auto& w : windows)
			if (w["status"] != "COMPLETE")
				result["status"] = "PARTIAL";
	}
	for (const auto& frame : reader.index().frames())
		if (frame.kind() == pb::MERGE_PROVENANCE) {
			pb::MergeProvenance provenance;
			recorder::validation::parse(provenance, reader.read(frame.ordinal()));
			result["merge"] = Json::parse(proto_json(provenance));
		}
	if (!gaps.empty())
		result["status"] = "PARTIAL";
	for (const auto& g : gaps)
		result["missing_evidence"].push_back(g);
	checkpoint(budget);
	return result;
}
}  // namespace etrace::toolkit
