#pragma once

#include <memory>
#include <string_view>

#include "agent/source/linux/abi.h"
#include "core/causality/contracts.h"

namespace etrace::agent::linux_source {

struct QuotaSample;
struct Membership;

class Decoder {
public:
	Decoder(const causality::SourceConfig& cfg, causality::IEventSink& sink);
	~Decoder();
	void consume(const linux_record& record);
	void quota(const QuotaSample& sample);
	void membership(Membership membership);
	void lost(uint64_t now, uint64_t count, std::string_view reason);
	void configure(uint64_t epoch, uint32_t events_per_second);

private:
	struct State;
	std::unique_ptr<State> state_;
};

}  // namespace etrace::agent::linux_source
