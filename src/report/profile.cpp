#include "report/result.h"

#include <map>
#include "model/offcpu_evidence.h"
#include "platform/digest.h"
#include "recorder/validate.h"
#include "toolkit/replay_service.h"
#include "wire/offcpu_kind.h"
#include "wire/wire.h"

namespace etrace::report {
namespace {
namespace pb = recorder::pb;
int64_t checked_duration(const model::OffCPUEvent& e) {
	if (unix_nano(e.start) < 0 || e.end < e.start)
		throw toolkit::InvalidInput("invalid wait interval");
	return e.duration().count();
}
Json original(const model::OffCPUEvent& e, const std::string& host, uint64_t ordinal, size_t index) {
	auto kind = wire::offcpu_kind(e.reason);
	Json hops = Json::array();
	for (const auto& h : e.chain) {
		if (hops.size() == 4)
			break;
		auto grade = hops.empty() && h.wake_evidence == model::Evidence::observed ? "OBSERVED" : "INFERRED";
		hops.push_back({{"comm", h.task.comm},
		                {"pid", h.task.pid},
		                {"tid", h.task.tid},
		                {"wait_grade", model::to_string(h.wait_evidence)},
		                {"grade", grade},
		                {"wake_stack", model::symbols(h.wake_stack)},
		                {"wait_stack", model::symbols(h.wait_stack)},
		                {"wait_ns", std::to_string(h.wait_ns)}});
	}
	return {{"frame", std::to_string(ordinal)},
	        {"host_id", host},
	        {"actor", std::to_string(e.task.pid) + ":" + std::to_string(e.task.tid)},
	        {"thread_birth_ns", std::to_string(e.thread_birth_ns)},
	        {"trace_id", e.trace.trace_id_hex()},
	        {"span_id", e.trace.span_id_hex()},
	        {"start_ns", std::to_string(unix_nano(e.start))},
	        {"end_ns", std::to_string(unix_nano(e.end))},
	        {"ordinal", std::to_string(index)},
	        {"comm", e.task.comm},
	        {"pid", e.task.pid},
	        {"tid", e.task.tid},
	        {"stack", model::symbols(e.stack)},
	        {"hops", std::move(hops)},
	        {"hop_limit_reached", e.chain.size() >= 4},
	        {"reason", model::to_string(e.reason)},
	        {"kind", kind ? causality::v1::ObservedInterval_Kind_Name(*kind) : ""},
	        {"duration_ns", std::to_string(e.duration().count())},
	        {"evidence_id", e.evidence_id}};
}
}  // namespace

void attach_profiles(Json& result, const recorder::ArchiveReader& reader, const causality::SolveBudget& budget) {
	const auto& meta = reader.metadata();
	std::map<std::string, Json> matches;
	std::map<std::string, std::string> signatures;
	for (const auto& win : result["windows"])
		for (const auto& obs : win["observations"]) {
			auto id = obs.at("evidence_ref").get<std::string>();
			if (!id.empty())
				matches[id] = nullptr;
		}
	uint64_t samples = 0, events = 0, open = 0, ns = 0;
	Json context = {{"hardware", nullptr},
	                {"driver", nullptr},
	                {"input_distribution", nullptr},
	                {"concurrency", nullptr},
	                {"scheduling_policy", nullptr}};
	bool first = true;
	Json slow = nullptr;
	int64_t longest = -1, open_bound = -1;
	for (const auto& frame : reader.index().frames()) {
		toolkit::checkpoint(budget);
		if (frame.kind() != pb::BATCH && frame.kind() != pb::OPEN_WAIT_SNAPSHOT)
			continue;
		auto bytes = reader.read(frame.ordinal());
		bool pending = frame.kind() == pb::OPEN_WAIT_SNAPSHOT;
		if (pending) {
			pb::OpenWaitSnapshot snapshot;
			recorder::validation::parse(snapshot, bytes);
			bytes = std::move(*snapshot.mutable_batch());
		}
		v1::Batch proto;
		recorder::validation::parse(proto, bytes);
		auto batch = wire::from_proto(proto);
		if (!batch.evidence_tenant.empty() && batch.evidence_tenant != meta.tenant())
			throw toolkit::InvalidInput("profile tenant mismatch");
		if (pending) {
			open += batch.events.size();
			for (auto& e : batch.events) {
				open_bound = std::max(open_bound, checked_duration(e));
			}
			continue;
		}
		for (auto& [name, value] : context.items()) {
			auto it = batch.resource.labels.find("etrace.compare." + name);
			if (it == batch.resource.labels.end() || it->second.empty() || it->second.size() > 256 ||
			    (!first && value != it->second))
				value = nullptr;
			else if (first)
				value = it->second;
		}
		first = false;
		samples += batch.offcpu.size();
		events += batch.events.size();
		for (size_t i = 0; i < batch.events.size(); ++i) {
			const auto& e = batch.events[i];
			auto duration = checked_duration(e);
			if (duration < 0 || uint64_t(duration) > UINT64_MAX - ns)
				throw toolkit::InvalidInput("invalid wait total");
			ns += duration;
			if (duration > longest) {
				longest = duration;
				slow = original(e, batch.resource.node, frame.ordinal(), i);
			}
			auto it = matches.find(e.evidence_id);
			if (it == matches.end())
				continue;
			auto hash = sha256_hex(proto.events(static_cast<int>(i)).SerializeAsString());
			auto [pos, inserted] = signatures.emplace(e.evidence_id, hash);
			if (batch.evidence_job != meta.job_id() ||
			    e.evidence_id != model::offcpu_evidence_id(batch, meta.job_id(), i) || pos->second != hash)
				it->second = "conflict";
			else if (inserted)
				it->second = original(e, batch.resource.node, frame.ordinal(), i);
		}
	}
	if (open_bound >= 0)
		result["open_wait_lower_bound_ns"] = std::to_string(open_bound);
	result["profile"] = {{"samples", std::to_string(samples)},         {"comparison_context", std::move(context)},
	                     {"closed_waits", std::to_string(events)},     {"open_waits", std::to_string(open)},
	                     {"observed_wait_sum_ns", std::to_string(ns)}, {"longest_wait", std::move(slow)}};
	for (auto& win : result["windows"])
		for (auto& obs : win["observations"]) {
			auto ref = obs.at("evidence_ref").get<std::string>();
			if (ref.empty())
				continue;
			auto& m = matches.at(ref);
			if (m.is_object() && m.at("kind") != "" && m.at("kind") == obs.at("type") &&
			    m.at("duration_ns") == obs.at("duration_ns") && m.at("host_id") == obs.at("host_id") &&
			    m.at("actor") == obs.at("actor") && obs.at("start").at("domain") == "unix" &&
			    obs.at("end").at("domain") == "unix" && m.at("start_ns") == obs.at("start").at("raw_ns") &&
			    m.at("end_ns") == obs.at("end").at("raw_ns"))
				obs["original_wait"] = m;
			else {
				win["missing_evidence"].push_back(m.is_null() ? "original_wait_missing"
				                                              : "original_wait_conflict");
				if (win["status"] == "COMPLETE")
					win["status"] = "PARTIAL";
			}
		}
}
}  // namespace etrace::report
