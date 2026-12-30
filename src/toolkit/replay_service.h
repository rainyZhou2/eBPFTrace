#pragma once

#include <vector>
#include "causality/partition/execution.h"
#include "causality/v1/service.pb.h"
#include "platform/error.h"

namespace etrace::toolkit {
class InvalidInput : public Error {
public:
	using Error::Error;
};
class Unsupported : public Error {
public:
	using Error::Error;
};
class Limit : public Error {
public:
	using Error::Error;
};
class Cancelled : public Error {
public:
	using Error::Error;
};

struct ReplayOptions {
	causality::SolveBudget budget;
	const causality::v1::ImpactFilter* impact = nullptr;
	causality::partition::Trial* shadow = nullptr;
	const causality::v1::WindowInput* preceding = nullptr;
	bool legacy = false;
	std::vector<causality::DeviceSource> reader_devices{};
};
void checkpoint(const causality::SolveBudget& budget);
causality::v1::Diagnosis replay(const causality::v1::WindowInput& input, ReplayOptions options = {});
std::string proto_json(const google::protobuf::Message& message);
}  // namespace etrace::toolkit
