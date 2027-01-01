#pragma once

#include <unordered_map>
#include "publisher.h"

namespace etrace::sdk {
class VerbsTracker {
public:
	VerbsTracker(Publisher& out, std::string device, uint8_t port, uint32_t qp, uint64_t lifetime,
	             bool receive = false);
	bool post(uint64_t id, uint64_t when, uint64_t* accepted = nullptr);
	bool complete(uint32_t qp, uint64_t id, bool success, uint64_t when, uint64_t* completed = nullptr);
	bool resume(uint64_t generation, uint64_t when);
	Json resource(uint64_t generation) const;

private:
	bool publish(uint64_t generation, uint64_t when, std::string_view action, bool success);
	Publisher& out_;
	std::string key_;
	uint32_t qp_;
	uint64_t next_ = 0;
	std::unordered_map<uint64_t, uint64_t> inflight_;
};
}  // namespace etrace::sdk
