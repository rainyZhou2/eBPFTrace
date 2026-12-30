#pragma once

#include <array>
#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <stop_token>
#include <vector>

#include "agent/source/linux/abi.h"

namespace etrace::agent::linux_source {

// One producer, one decoder. A withdrawn slot can be reused immediately:
// the retired mailbox stays alive for readers holding its old generation.
class TargetInbox {
public:
	TargetInbox(uint32_t pid, uint32_t generation);
	void push(linux_record record);
	size_t drain(std::stop_token stop, std::vector<linux_record>& out);
	uint64_t lost();

	const uint32_t pid, generation;
	static constexpr size_t capacity = 2048;

private:
	std::mutex mutex_;
	std::condition_variable_any ready_;
	std::vector<linux_record> records_;
	uint64_t drops_ = 0;
};

class TargetTable {
public:
	// A single writer serializes prepare/publish/withdraw with kernel map changes.
	std::shared_ptr<TargetInbox> prepare(uint32_t pid);
	void publish(const std::shared_ptr<TargetInbox>& inbox);
	void withdraw(const TargetInbox& inbox);
	void route(const linux_record& record) const;

private:
	std::array<std::atomic<std::shared_ptr<TargetInbox>>, LS_MAX_TARGETS> slots_{};
	std::array<uint32_t, LS_MAX_TARGETS> serials_{};
};

}  // namespace etrace::agent::linux_source
