#include "app/protobuf_input.h"
#include "app/replay.h"
#include "causality/v1/shadow.pb.h"
#include "platform/flags.h"
#include "toolkit/replay_service.h"

namespace etrace::app::causality_cli {
using etrace::causality::SolveBudget;
namespace facts = etrace::causality::v1;
int replay(const std::vector<std::string>& args, std::ostream& out, std::ostream& err) {
	std::string path = "-", preceding;
	bool json_input = false, impact = false;
	uint32_t shards = 0;
	flags::FlagSet parser("causality-replay", err);
	parser.string("input", path, "WindowInput binary protobuf file, or - for stdin");
	parser.string("preceding", preceding, "preceding sealed window ending at the current window start");
	parser.boolean("impact", impact, "replay a sealed impact window with its original resource filter");
	parser.unsigned32("partition-shadow", shards, "check one window against 1 to 512 in-memory shards");
	parser.boolean("json", json_input, "read WindowInput as protobuf JSON");
	try {
		parser.parse(args);
		namespace partition = etrace::causality::partition;
		if (shards && (impact || !preceding.empty() || shards > partition::max_shards))
			throw Error("partition shadow requires a single execution window and at most 512 shards");
		SolveBudget budget;
		facts::WindowInput input;
		facts::ImpactFilter filter;
		if (impact) {
			if (!preceding.empty())
				throw Error("impact replay requires one sealed window");
			auto envelope = read_input<facts::ImpactReplay>(path, budget.max_input_bytes, json_input);
			input.Swap(envelope.mutable_window());
			filter.Swap(envelope.mutable_filter());
		} else
			input = read_input<facts::WindowInput>(path, budget.max_input_bytes, json_input);
		facts::WindowInput previous;
		if (!preceding.empty()) {
			if (preceding == "-" && path == "-")
				throw Error("only one window may use stdin");
			const auto bytes = input.ByteSizeLong();
			if (bytes >= budget.max_input_bytes)
				throw Error("window_too_large");
			previous =
			        read_input<facts::WindowInput>(preceding, budget.max_input_bytes - bytes, json_input);
		}
		partition::Trial trial{shards};
		auto result = toolkit::replay(input, {budget, impact ? &filter : nullptr, shards ? &trial : nullptr,
		                                      preceding.empty() ? nullptr : &previous, true});
		if (shards) {
			err << "partition_shadow=" << partition::describe(trial.status) << " shards=" << shards
			    << " nodes=" << trial.processed << " boundary_edges=" << trial.boundary_edges << '\n';
			if (trial.status != partition::Status::ok)
				return 2;
		}
		out << toolkit::proto_json(result) << '\n';
		return result.status() == "FAILED" ? 2 : 0;
	} catch (const flags::HelpRequested&) {
		return 0;
	} catch (const std::exception& e) {
		err << "etrace causality-replay: " << e.what() << '\n';
		return 1;
	}
}

}  // namespace etrace::app::causality_cli
