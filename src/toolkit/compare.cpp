#include "toolkit/analyze.h"

namespace etrace::toolkit {
using recorder::ArchiveReader;
using report::Json;

Json compare(const ArchiveReader& a, const ArchiveReader& b, const Request& req) {
	if (a.metadata().tenant() != b.metadata().tenant())
		throw InvalidInput("different tenants");
	auto left = analyze(a, req), right = analyze(b, req);
	Json changes = Json::object();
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
	for (auto& [name, value] : left.at("metrics").items()) {
		auto next = right.at("metrics").value(name, Json(nullptr));
		Json delta = nullptr;
		if (value.is_string() && next.is_string()) {
			auto x = std::stoull(value.get<std::string>()), y = std::stoull(next.get<std::string>());
			delta = y >= x ? std::to_string(y - x) : "-" + std::to_string(x - y);
		}
		changes[name] = {{"before", value}, {"after", next}, {"difference_ns", delta}};
	}
	return {{"schema", "etrace.compare/v1"},
	        {"status", "PARTIAL"},
	        {"before", a.id()},
	        {"after", b.id()},
	        {"metrics", std::move(changes)},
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
