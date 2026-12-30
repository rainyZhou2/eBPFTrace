#include "agent/source/linux/targets.h"

#include <chrono>
#include <stdexcept>
#include <utility>

namespace etrace::agent::linux_source {

TargetInbox::TargetInbox(uint32_t pid, uint32_t generation) : pid(pid), generation(generation) {
	records_.reserve(capacity);
}

void TargetInbox::push(linux_record record) {
	if (record.tgid != pid || (record.revision >> 32) != generation)
		return;
	if ((record.kind == LS_WAKING || record.kind == LS_IN || record.kind == LS_PREEMPT ||
	     record.kind == LS_PI_PRIORITY) &&
	    (record.object >> 32) != pid) {
		record.object = 0;
		record.peer_start = 0;
		record.peer_priority = 0;
	}
	std::lock_guard lock(mutex_);
	if (records_.size() == capacity) {
		++drops_;
		return;
	}
	records_.push_back(record);
	if (records_.size() == 1)
		ready_.notify_one();
}

size_t TargetInbox::drain(std::stop_token stop, std::vector<linux_record>& out) {
	std::unique_lock lock(mutex_);
	ready_.wait_for(lock, stop, std::chrono::milliseconds{50}, [&] { return !records_.empty(); });
	const auto count = records_.size();
	out.insert(out.end(), records_.begin(), records_.end());
	records_.clear();
	return count;
}

uint64_t TargetInbox::lost() {
	std::lock_guard lock(mutex_);
	return std::exchange(drops_, 0);
}

std::shared_ptr<TargetInbox> TargetTable::prepare(uint32_t pid) {
	if (!pid || pid > INT32_MAX)
		throw std::runtime_error("invalid_linux_target");
	size_t slot = slots_.size();
	for (size_t i = 0; i < slots_.size(); ++i) {
		if (auto inbox = slots_[i].load()) {
			if (inbox->pid == pid)
				throw std::runtime_error("duplicate_linux_target");
		} else if (slot == slots_.size() && serials_[i] < UINT32_MAX / LS_MAX_TARGETS) {
			slot = i;
		}
	}
	if (slot == slots_.size())
		throw std::runtime_error("linux_target_limit");
	const uint32_t generation = ++serials_[slot] * LS_MAX_TARGETS + slot;
	return std::make_shared<TargetInbox>(pid, generation);
}

void TargetTable::publish(const std::shared_ptr<TargetInbox>& inbox) {
	slots_[inbox->generation % LS_MAX_TARGETS].store(inbox);
}

void TargetTable::withdraw(const TargetInbox& inbox) {
	auto& slot = slots_[inbox.generation % LS_MAX_TARGETS];
	if (slot.load().get() == &inbox)
		slot.store(nullptr);
}

void TargetTable::route(const linux_record& record) const {
	const auto generation = record.revision >> 32;
	if (auto inbox = slots_[generation % LS_MAX_TARGETS].load())
		inbox->push(record);
}

}  // namespace etrace::agent::linux_source
