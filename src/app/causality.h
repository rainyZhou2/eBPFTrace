#pragma once

#include <iosfwd>
#include <stop_token>
#include <string>
#include <vector>

#include "agent/exporter/grpc.h"
#include "app/replay.h"
#include "platform/config.h"

namespace etrace::app::causality_cli {

struct PushConfig {
	etrace::agent::grpcexp::Options collector;
	std::string input;
	std::string input_format = "protobuf";
	void validate() const;
};

void decode_fields(config::Fields& f, PushConfig& c);
void push(std::stop_token stop, const PushConfig& c);

}  // namespace etrace::app::causality_cli
