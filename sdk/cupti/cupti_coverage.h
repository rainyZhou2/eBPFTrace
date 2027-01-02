// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <map>
#include <memory>
#include <string>
#include "publisher.h"

namespace etrace::sdk {

// Owned solely by the CUPTI encoder thread. Only the drained queue may issue a terminal receipt.
class CuptiCoverage {
public:
	CuptiCoverage();
	void open(Publisher& out, uint64_t ns);
	bool enabled() const { return !path_.empty(); }
	void device(Publisher& out, uint32_t ordinal, const std::string& uuid, const std::string& physical);
	void context(Publisher& out, uint32_t ordinal, uint32_t id);
	bool registered(uint32_t ordinal) const;
	bool peer_copy(uint32_t device, uint32_t peer, Json& resources);
	void synchronized(uint32_t id, uint64_t ns, uint64_t sequence);
	void send(Publisher& out, uint32_t ordinal, uint32_t context, Json fact, uint64_t ns);
	void heartbeat(Publisher& out, uint64_t lost, bool invalidated) const;
	void finish(Publisher& out, uint64_t lost, bool invalidated);

private:
	struct Device {
		Json scope, parent;
		std::unique_ptr<Publisher> source;
		Json records = Json::array();
		uint64_t epoch = 0, last_end = 0;
		bool invalid = false;
		bool peer_activity = false;
	};
	struct Context {
		uint32_t ordinal = 0;
		uint64_t completed = 0, sequence = 0;
	};
	struct ContextResource {
		uint32_t id = 0;
		std::string source, host;
		Json resource;
	};
	ContextResource last_context_;
	DeviceCatalog catalog_;
	std::map<uint32_t, Device> devices_;
	std::map<uint32_t, Context> contexts_;
	std::string path_;
	bool unsupported_ = false;
	uint64_t opened_ = 0;
	size_t recorded_ = 0;
};
}  // namespace etrace::sdk
