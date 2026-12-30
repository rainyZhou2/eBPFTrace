#include "app/causality.h"
#include "causality/impact.h"
#include "causality/manifest.h"
#include "causality/partition/execution.h"
#include "causality/solver_policy.h"
#include "causality/stage_replay.h"
#include "causality/v1/shadow.pb.h"

#include <google/protobuf/json/json.h>

#include <array>
#include <fstream>
#include <iostream>
#include <utility>

#include "causality/engine.h"
#include "core/causality/facts.h"
#include "core/causality/ingest.h"
#include "platform/flags.h"

namespace etrace::app::causality_cli {
namespace {

using etrace::causality::kFactBatchBytes;
using etrace::causality::SolveBudget;
using etrace::causality::stable;
using etrace::causality::verify_manifest;
namespace facts = etrace::causality::v1;

template <class Message>
Message read_input(const std::string& path, size_t limit, bool json = false) {
	std::ifstream file;
	if (path != "-") {
		file.open(path, std::ios::binary);
		if (!file) {
			throw Error("cannot open protobuf input");
		}
	}
	auto& input = path == "-" ? std::cin : file;
	std::string bytes;
	std::array<char, 8192> chunk{};
	while (input.read(chunk.data(), chunk.size()) || input.gcount()) {
		auto n = static_cast<size_t>(input.gcount());
		if (n > limit - bytes.size()) {
			throw Error("protobuf input exceeds the byte limit");
		}
		bytes.append(chunk.data(), n);
	}
	Message message;
	if (!input.eof())
		throw Error("failed reading input");
	if (json) {
		if (!google::protobuf::json::JsonStringToMessage(bytes, &message).ok() ||
		    message.ByteSizeLong() > limit)
			throw Error("cannot decode JSON input");
	} else if (!message.ParseFromString(bytes)) {
		throw Error("cannot decode protobuf input");
	}
	return message;
}

}  // namespace

void decode_fields(config::Fields& f, PushConfig& c) {
	f("collector", c.collector)("input", c.input)("input_format", c.input_format);
}

void PushConfig::validate() const {
	collector.validate();
	if (input_format != "json" && input_format != "protobuf")
		throw Error("invalid input format");
	if (!collector.tls.enabled || input.empty()) {
		throw Error("causality push requires TLS and an input path");
	}
}

void push(std::stop_token stop, const PushConfig& c) {
	auto batch = read_input<facts::FactBatch>(c.input, kFactBatchBytes, c.input_format == "json");
	etrace::agent::grpcexp::Exporter(c.collector).export_facts(stop, batch);
}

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
			if (!input.has_manifest() || !verify_manifest(input) || input.revision() != 1 ||
			    input.target().ByteSizeLong() || !stable(filter.resource()) ||
			    filter.input_cutoff_ns() <= 0 || filter.input_cutoff_ns() != input.manifest().cutoff_ns())
				throw Error("invalid impact snapshot or resource filter");
		} else
			input = read_input<facts::WindowInput>(path, budget.max_input_bytes, json_input);
		facts::Diagnosis result;
		if (preceding.empty()) {
			if (!restore_solver_policy(input, budget))
				throw Error("unsupported solver policy or budget");
			if (shards) {
				partition::Trial trial{shards};
				result = partition::compare(input, budget, trial);
				err << "partition_shadow=" << partition::describe(trial.status) << " shards=" << shards
				    << " nodes=" << trial.processed << " boundary_edges=" << trial.boundary_edges
				    << '\n';
				if (trial.status != partition::Status::ok)
					return 2;
			} else {
				result = impact ? solve_impact(input, filter, budget) : solve(input, budget);
			}
		} else {
			if (preceding == "-" && path == "-")
				throw Error("only one window may use stdin");
			const auto bytes = input.ByteSizeLong();
			if (bytes >= budget.max_input_bytes)
				throw Error("window_too_large");
			auto previous =
			        read_input<facts::WindowInput>(preceding, budget.max_input_bytes - bytes, json_input);
			result = replay_stages(std::move(previous), std::move(input), budget);
		}
		std::string json;
		google::protobuf::json::PrintOptions options;
		options.preserve_proto_field_names = true;
		options.always_print_fields_with_no_presence = true;
		if (!google::protobuf::json::MessageToJsonString(result, &json, options).ok()) {
			throw Error("cannot encode the diagnosis");
		}
		out << json << '\n';
		return result.status() == "FAILED" ? 2 : 0;
	} catch (const flags::HelpRequested&) {
		return 0;
	} catch (const std::exception& e) {
		err << "etrace causality-replay: " << e.what() << '\n';
		return 1;
	}
}

}  // namespace etrace::app::causality_cli
