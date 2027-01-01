#include "toolkit/replay_service.h"

#include <google/protobuf/json/json.h>
#include "causality/impact.h"
#include "causality/manifest.h"
#include "causality/solver_policy.h"
#include "causality/stage_replay.h"
#include "core/causality/facts.h"

namespace etrace::toolkit {
using namespace causality;
namespace facts = causality::v1;

void checkpoint(const causality::SolveBudget& budget) {
	if (budget.stop.stop_requested())
		throw Cancelled("cancelled");
	if (budget.interrupted())
		throw Limit("deadline_exceeded");
}

facts::Diagnosis replay(const facts::WindowInput& input, ReplayOptions options) {
	auto& budget = options.budget;
	checkpoint(budget);
	if (!options.reader_devices.empty()) {
		if (options.legacy || options.impact || options.preceding || options.shadow ||
		    !device_source_error(options.reader_devices).empty() ||
		    std::ranges::any_of(options.reader_devices,
		                        [&](const auto& source) { return source.job != input.job_id(); }))
			throw InvalidInput("invalid reader device authority");
	}
	if (options.shadow && (options.impact || options.preceding || options.shadow->shards == 0 ||
	                       options.shadow->shards > causality::partition::max_shards))
		throw InvalidInput("partition shadow requires a single execution window and at most 512 shards");
	if (options.impact && options.preceding)
		throw InvalidInput("impact replay requires one sealed window");
	if (options.impact && (!input.has_manifest() || !verify_manifest(input) || input.revision() != 1 ||
	                       input.target().ByteSizeLong() || !stable(options.impact->resource()) ||
	                       options.impact->input_cutoff_ns() <= 0 ||
	                       options.impact->input_cutoff_ns() != input.manifest().cutoff_ns()))
		throw InvalidInput("invalid impact snapshot or resource filter");
	if (!options.legacy) {
		if (!input.has_manifest() || !input.has_solver_policy() || !verify_manifest(input))
			throw InvalidInput("invalid sealed window");
		if (input.ByteSizeLong() > budget.max_input_bytes)
			throw Limit("window_too_large");
		if (options.preceding || options.shadow)
			throw Unsupported("unsupported replay mode");
	}
	if (options.preceding)
		return replay_stages(*options.preceding, input, budget);
	const bool restored = options.impact || options.shadow ? restore_solver_policy(input, budget)
	                                                       : restore_archive_policy(input, budget);
	if (!restored)
		throw Unsupported("unsupported solver policy or budget");
	if (!options.legacy) {
		// Imported policies describe the producer, they cannot grant the reader ownership.
		budget.trusted_memberships.clear();
		budget.device_sources.clear();
		if (!input.truncated() && !input.targeted_slice())
			budget.device_sources = std::move(options.reader_devices);
		budget.reference_baseline_ns.reset();
		budget.reference_model.clear();
	}
	auto result = options.shadow   ? causality::partition::compare(input, budget, *options.shadow)
	              : options.impact ? solve_impact(input, *options.impact, budget)
	                               : solve(input, budget);
	checkpoint(budget);
	return result;
}

std::string proto_json(const google::protobuf::Message& message) {
	google::protobuf::json::PrintOptions options;
	options.preserve_proto_field_names = true;
	options.always_print_fields_with_no_presence = true;
	std::string json;
	if (!google::protobuf::json::MessageToJsonString(message, &json, options).ok())
		throw Error("cannot encode protobuf JSON");
	return json;
}
}  // namespace etrace::toolkit
