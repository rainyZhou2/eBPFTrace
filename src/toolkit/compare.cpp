#include "toolkit/analyze.h"

#include <algorithm>
#include <map>
#include "causality/solver_policy.h"
#include "core/causality/facts.h"
#include "platform/digest.h"
#include "recorder/reduction.h"
#include "recorder/validate.h"

namespace etrace::toolkit {
using recorder::ArchiveReader;
using report::Json;
namespace {
namespace fv = causality::v1;
namespace pb = recorder::pb;

Json metric_changes(const Json& left, const Json& right) {
	Json changes = Json::object();
	for (const auto& [name, value] : left.items()) {
		auto next = right.value(name, Json(nullptr));
		Json delta = nullptr;
		if (value.is_string() && next.is_string()) {
			auto x = std::stoull(value.get<std::string>()), y = std::stoull(next.get<std::string>());
			delta = y >= x ? std::to_string(y - x) : "-" + std::to_string(x - y);
		}
		changes[name] = {{"before", value}, {"after", next}, {"difference_ns", delta}};
	}
	return changes;
}

using Edges = std::map<std::string, std::vector<Json>>;
struct Snapshot {
	Json meta, metrics, branches;
	Edges edges;
};

fv::Diagnosis saved_baseline(const ArchiveReader& reader, const recorder::SealedWindow& sealed,
                             const causality::SolveBudget& budget) {
	const auto& w = sealed.input;
	const auto& policy = w.solver_policy();
	fv::Diagnosis d;
	pb::ReplayReceipt receipt;
	bool reported = false, bound = false;
	for (const auto& frame : reader.index().frames()) {
		checkpoint(budget);
		if (frame.batch_or_object_id() != sealed.id)
			continue;
		if (frame.kind() == pb::DIAGNOSIS) {
			if (reported || frame.raw_len() > budget.max_result_bytes)
				throw InvalidInput("ambiguous or excessive baseline diagnosis");
			recorder::validation::parse(d, reader.read(frame.ordinal()));
			reported = true;
		} else if (frame.kind() == pb::REPLAY_RECEIPT) {
			if (bound)
				throw InvalidInput("ambiguous baseline receipt");
			recorder::validation::parse(receipt, reader.read(frame.ordinal()));
			bound = true;
		}
	}
	if (!reported || !bound)
		throw Unsupported("old rules require a saved baseline diagnosis and receipt");
	if (receipt.window_id() != sealed.id || receipt.policy_digest() != w.manifest().policy_digest() ||
	    receipt.algorithm_build() != policy.algorithm_version() + "/" + policy.rule_version() ||
	    d.graph_revision() != w.revision() || causality::key(d.target()) != causality::key(w.target()) ||
	    (d.status() != "COMPLETE" && d.status() != "PARTIAL"))
		throw InvalidInput("baseline scope or receipt mismatch");
	return d;
}

Snapshot snapshot(const ArchiveReader& reader, recorder::SealedWindow& sealed, bool baseline,
                  const causality::SolveBudget& budget) {
	const auto& w = sealed.input;
	const auto& policy = w.solver_policy();
	const bool saved = baseline && (policy.rule_version() != causality::kExecutionRules ||
	                                policy.algorithm_version() != causality::kSolverAlgorithm);
	auto d = saved ? saved_baseline(reader, sealed, budget) : replay(w, {budget});
	if (d.status() == "FAILED")
		throw InvalidInput("rule comparison replay failed");
	if (d.ByteSizeLong() > budget.max_result_bytes)
		throw Limit("comparison diagnosis too large");
	Snapshot result;
	result.meta = {{"archive_id", reader.id()},
	               {"window_digest", sealed.digest},
	               {"revision", std::to_string(w.revision())},
	               {"algorithm", policy.algorithm_version()},
	               {"rules", policy.rule_version()},
	               {"policy_digest", w.manifest().policy_digest()},
	               {"metric_semantics_version", d.metric_semantics_version()},
	               {"status", d.status()},
	               {"source", saved ? "unverified_saved_diagnosis" : "recomputed"}};
	auto ns = [](bool present, uint64_t value) { return present ? Json(std::to_string(value)) : Json(nullptr); };
	const auto& path = d.critical_path();
	result.metrics = {
	        {"thread_blocked_ns", ns(d.has_thread_blocked_ns(), d.thread_blocked_ns())},
	        {"critical_path_delay_ns", ns(d.has_critical_path_delay_ns(), d.critical_path_delay_ns())},
	        {"critical_path_lower_ns", ns(path.has_duration(), path.duration().lower_ns())},
	        {"critical_path_upper_ns", ns(path.duration().has_upper_ns(), path.duration().upper_ns())},
	        {"peer_gpu_impact_ns", ns(d.has_peer_gpu_impact_ns(), d.peer_gpu_impact_ns())},
	        {"peer_gpu_impact_upper_ns", ns(d.has_peer_gpu_impact_upper_ns(), d.peer_gpu_impact_upper_ns())},
	        {"peer_partition_impact_ns", ns(d.has_peer_partition_impact_ns(), d.peer_partition_impact_ns())},
	        {"peer_partition_impact_upper_ns",
	         ns(d.has_peer_partition_impact_upper_ns(), d.peer_partition_impact_upper_ns())}};
	auto raw = Json::parse(proto_json(d));
	encode(raw, budget);
	auto collect = [&](Json& edges, const char* kind) {
		for (auto& edge : edges) {
			checkpoint(budget);
			if (!edge.contains("prerequisite") || !edge.contains("dependent"))
				throw InvalidInput("missing comparison edge endpoint");
			edge["kind"] = kind;
			if (edge.contains("evidence_refs"))
				std::sort(edge["evidence_refs"].begin(), edge["evidence_refs"].end());
			auto id =
			        Json::array({kind, edge.at("prerequisite"), edge.at("dependent"), edge.at("relation")});
			result.edges[id.dump()].push_back(std::move(edge));
		}
	};
	collect(raw.at("edges"), "event");
	collect(raw.at("aggregate_edges"), "aggregate");
	for (auto& group : raw.at("collectives"))
		collect(group.at("propagation"), "propagation");
	result.branches = Json::array();
	if (d.has_critical_path()) {
		auto& critical = raw.at("critical_path");
		result.branches = std::move(critical.at("branches"));
		std::sort(result.branches.begin(), result.branches.end());
		if (result.branches.empty() &&
		    (!critical.at("critical_nodes").empty() || !critical.at("critical_node_refs").empty()))
			result.branches.push_back({{"nodes", critical.at("critical_nodes")},
			                           {"node_refs", critical.at("critical_node_refs")}});
	}
	return result;
}

int strength(const Json& edge) {
	const auto& grade = edge.at("grade");
	if (grade == "SEMANTIC")
		return 3;
	if (grade == "OBSERVED")
		return 2;
	return grade == "INFERRED" ? 1 : 0;
}

void diff_edges(Json& diff, std::vector<Json>& left, std::vector<Json>& right) {
	std::sort(left.begin(), left.end());
	std::sort(right.begin(), right.end());
	auto unmatched = [](const auto& a, const auto& b) {
		std::vector<Json> out;
		std::set_difference(a.begin(), a.end(), b.begin(), b.end(), std::back_inserter(out));
		std::stable_sort(out.begin(), out.end(),
		                 [](const auto& x, const auto& y) { return strength(x) > strength(y); });
		return out;
	};
	auto old = unmatched(left, right), next = unmatched(right, left);
	for (size_t i = 0; i < std::max(old.size(), next.size()); ++i) {
		if (i >= old.size())
			diff["added_edges"].push_back(std::move(next[i]));
		else if (i >= next.size())
			diff["removed_edges"].push_back(std::move(old[i]));
		else {
			const int change = strength(next[i]) - strength(old[i]);
			const auto* kind = change < 0   ? "downgraded_edges"
			                   : change > 0 ? "upgraded_edges"
			                                : "changed_edges";
			diff[kind].push_back({{"before", std::move(old[i])}, {"after", std::move(next[i])}});
		}
	}
}
}  // namespace

Json rule_diff(const ArchiveReader& a, const ArchiveReader& b, const Request& req) {
	if (a.metadata().tenant() != b.metadata().tenant() || a.metadata().job_id() != b.metadata().job_id() ||
	    a.metadata().run_id() != b.metadata().run_id() || req.derive || req.target || req.impact)
		throw InvalidInput("rule comparison requires sealed windows from the same run");
	auto first = recorder::sealed_window(a, req.window, req.budget);
	auto second = recorder::sealed_window(b, req.window, req.budget);
	if (causality::key(first.input.target()) != causality::key(second.input.target()))
		throw InvalidInput("rule comparison targets differ");
	auto left = snapshot(a, first, true, req.budget), right = snapshot(b, second, false, req.budget);
	for (auto* input : {&first.input, &second.input}) {
		input->clear_revision();
		input->clear_manifest();
		input->mutable_solver_policy()->clear_rule_version();
		input->mutable_solver_policy()->clear_algorithm_version();
	}
	const bool same = first.input.SerializeAsString() == second.input.SerializeAsString();
	Json diff = {{"schema", "etrace.rule-diff/v1"},
	             {"status", "PARTIAL"},
	             {"provenance_verified", false},
	             {"before", std::move(left.meta)},
	             {"after", std::move(right.meta)},
	             {"same_evidence_and_budget", same},
	             {"metrics", metric_changes(left.metrics, right.metrics)},
	             {"branch_switch", left.branches != right.branches},
	             {"before_branches", std::move(left.branches)},
	             {"after_branches", std::move(right.branches)}};
	for (const auto* field :
	     {"added_edges", "removed_edges", "downgraded_edges", "upgraded_edges", "changed_edges"})
		diff[field] = Json::array();
	for (auto& [id, edges] : left.edges) {
		checkpoint(req.budget);
		diff_edges(diff, edges, right.edges[id]);
		right.edges.erase(id);
	}
	for (auto& [id, edges] : right.edges) {
		checkpoint(req.budget);
		std::vector<Json> empty;
		diff_edges(diff, empty, edges);
	}
	encode(diff, req.budget);
	return diff;
}

Json compare(const ArchiveReader& a, const ArchiveReader& b, const Request& req) {
	if (a.metadata().tenant() != b.metadata().tenant())
		throw InvalidInput("different tenants");
	auto left = analyze(a, req), right = analyze(b, req);
	Json dimensions = Json::object();
	Json gaps = Json::array({"independent_control_required"});
	auto check = [&](const std::string& name, const Json& x, const Json& y) {
		auto unknown = [](const Json& v) {
			return v.is_null() || (v.is_string() && (v == "" || v == "unknown")) ||
			       (v.is_number() && v == 0);
		};
		const auto state = (unknown(x) || unknown(y)) ? "unknown" : x == y ? "equal" : "different";
		dimensions[name] = state;
		if (std::string_view(state) != "equal")
			gaps.push_back(name + "_" + state);
	};
	const auto missing = Json(nullptr);
	const auto lhs = left.value("workload", Json::object());
	const auto rhs = right.value("workload", Json::object());
	for (const char* name : {"model", "model_version", "engine_version", "comparison_key", "phase", "world_size",
	                         "parallel_mode", "parallel_group", "measurement_scope"})
		check(name, lhs.value(name, missing), rhs.value(name, missing));
	for (const char* name : {"algorithm", "rules", "metric_semantics_version", "clock_quality"})
		check(name, left.value(name, missing), right.value(name, missing));
	check("capture_policy", a.metadata().effective_policy(), b.metadata().effective_policy());
	for (const auto& [name, value] : left.at("profile").at("comparison_context").items())
		check(name, value, right.at("profile").at("comparison_context").at(name));
	if (left.at("status") != "COMPLETE" || right.at("status") != "COMPLETE")
		gaps.push_back("incomplete_input");
	if (a.id() == b.id())
		gaps.push_back("same_archive");
	return {{"schema", "etrace.compare/v1"},
	        {"status", "PARTIAL"},
	        {"before", a.id()},
	        {"after", b.id()},
	        {"metrics", metric_changes(left.at("metrics"), right.at("metrics"))},
	        {"gain_ns", nullptr},
	        {"missing_evidence", std::move(gaps)},
	        {"dimensions", std::move(dimensions)},
	        {"scope", "observed_differences"},
	        {"same_job", a.metadata().job_id() == b.metadata().job_id()},
	        {"same_policy", !a.metadata().effective_policy().empty() &&
	                                a.metadata().effective_policy() == b.metadata().effective_policy()},
	        {"before_profile", left["profile"]},
	        {"after_profile", right["profile"]}};
}

}  // namespace etrace::toolkit
