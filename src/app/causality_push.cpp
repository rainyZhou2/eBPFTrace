#include "app/causality.h"
#include "app/protobuf_input.h"
#include "core/causality/ingest.h"

namespace etrace::app::causality_cli {
using etrace::causality::kFactBatchBytes;
namespace facts = etrace::causality::v1;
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

}  // namespace etrace::app::causality_cli
