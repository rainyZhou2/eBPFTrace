#include "app/causality.h"

#include <google/protobuf/json/json.h>

#include <array>
#include <fstream>
#include <iostream>

#include "causality/engine.h"
#include "core/causality/ingest.h"
#include "platform/flags.h"

namespace etrace::app::causality_cli {
namespace {

using etrace::causality::kFactBatchBytes;
using etrace::causality::SolveBudget;
namespace facts = etrace::causality::v1;

template <class Message>
Message read_input(const std::string& path, size_t limit) {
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
	if (!input.eof() || !message.ParseFromString(bytes)) {
		throw Error("cannot decode protobuf input");
	}
	return message;
}

}  // namespace

void decode_fields(config::Fields& f, PushConfig& c) {
	f("collector", c.collector)("input", c.input);
}

void PushConfig::validate() const {
	collector.validate();
	if (!collector.tls.enabled || input.empty()) {
		throw Error("causality push requires TLS and a protobuf input path");
	}
}

void push(std::stop_token stop, const PushConfig& c) {
	auto batch = read_input<facts::FactBatch>(c.input, kFactBatchBytes);
	etrace::agent::grpcexp::Exporter(c.collector).export_facts(stop, batch);
}

int replay(const std::vector<std::string>& args, std::ostream& out, std::ostream& err) {
	std::string path = "-";
	flags::FlagSet parser("causality-replay", err);
	parser.string("input", path, "WindowInput binary protobuf file, or - for stdin");
	try {
		parser.parse(args);
		const SolveBudget budget;
		auto input = read_input<facts::WindowInput>(path, budget.max_input_bytes);
		const auto result = solve(input, budget);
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
