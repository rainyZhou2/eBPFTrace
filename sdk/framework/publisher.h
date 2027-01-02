#pragma once

#include <sys/un.h>
#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <map>
#include <mutex>
#include <span>
#include <string>
#include <string_view>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

#include <nlohmann/json.hpp>

namespace etrace::sdk {
using Json = nlohmann::json;
constexpr uint64_t add_loss(uint64_t a, uint64_t b) noexcept {
	return b > UINT64_MAX - a ? UINT64_MAX : a + b;
}
uint64_t unix_ns() noexcept;
uint64_t setting(const char* name);
Json sdk_document(const char* name, size_t limit, std::string fallback = {});
uint64_t json_uint(const Json& field);
// Reuse the string buffer of a repeated JSON field without retaining the input.
void assign_json_text(Json& field, std::string_view value);
bool supports(unsigned tag) noexcept;
Json identity(std::string_view kind, std::string_view value, uint64_t generation, std::string_view scope);

struct DeviceRegistration {
	std::string physical_uuid;
	uint64_t generation = 0, physical_generation = 0;
	std::string source;
	uint64_t epoch = 0;
};
using DeviceCatalog = std::map<std::string, DeviceRegistration, std::less<>>;
DeviceCatalog load_device_catalog();

struct PublisherEndpoint {
	std::string path, host, job;
	uint64_t clock_error_ns;
	bool receipts;
};

// One writer per source. Failed sends consume sequence numbers.
class Publisher {
public:
	explicit Publisher(std::string provider, bool background_yield = false, std::string instance = {});
	Publisher(std::string provider, const PublisherEndpoint& endpoint, bool background_yield,
	          std::string instance = {});
	~Publisher();
	Publisher(const Publisher&) = delete;
	Publisher& operator=(const Publisher&) = delete;
	const std::string& instance() const { return instance_; }
	const std::string& host() const { return host_; }
	const std::string& job() const { return job_; }
	uint64_t clock_error_ns() const noexcept { return error_; }
	Json thread(uint32_t pid, uint32_t tid) const;
	Json stamp(uint64_t ns) const;
	Json stamp(uint64_t ns, std::string_view domain, uint64_t uncertainty_ns) const;
	bool send(Json event, uint64_t ns) noexcept;
	// The writer supplies a fresh stamp on each call. Rewrites the envelope in
	// place, including the source and sequence, and never retains the buffer.
	bool send_stamped(Json& event) noexcept;
	void gap(uint64_t count, std::string_view reason) noexcept;
	uint64_t dropped() const { return dropped_.load(); }
	uint64_t gaps() const { return gaps_; }
	uint64_t sequence() const { return sequence_; }
	bool receipts() const { return receipts_; }
	uint64_t receipt_errors() const { return receipt_errors_; }
	bool pulse(bool final = false) noexcept;

private:
	bool send_event(Json& event, uint64_t ns) noexcept;
	std::string provider_, instance_, host_, job_;
	uint64_t error_, sequence_ = 0, gaps_ = 0;
	std::atomic<uint64_t> dropped_{0};
	sockaddr_un address_{};
	int fd_ = -1;
	pid_t pid_;
	bool background_yield_ = false;
	bool receipts_ = false, closed_ = false;
	uint64_t sent_ = 0, pulse_ = 0, receipt_errors_ = 0;
};

template <class Record, class Codec>
class AsyncPublisher {
	static_assert(std::is_nothrow_default_constructible_v<Record> && std::is_nothrow_copy_assignable_v<Record>);
	struct Slot {
		Record value{};
		uint64_t missing_before = 0;
	};

public:
	explicit AsyncPublisher(const char* provider, size_t capacity = 4096, Codec codec = Codec{})
	    : destination_(provider, true), codec_(std::move(codec)), queue_(capacity), worker_([this] { run(); }) {}
	~AsyncPublisher() { finish(); }
	// Stop producers first. Only external owners may join the encoder thread.
	void finish() noexcept {
		std::call_once(shutdown_, [this] {
			{
				std::lock_guard guard(mutex_);
				closing_ = true;
			}
			ready_.notify_one();
			worker_.join();
			if constexpr (requires { codec_.finish(destination_, dropped()); }) {
				try {
					codec_.finish(destination_, observed_loss());
				} catch (...) {
					record_failure(1);
					destination_.gap(1, "provider_finish_failed");
				}
			}
			destination_.pulse(true);
			record_failure(destination_.receipt_errors());
		});
	}
	bool push(const Record& record) noexcept { return push_batch(std::span(&record, 1)) == 1; }
	// Accept a FIFO prefix and account for every rejected record. The caller retains the input.
	size_t push_batch(std::span<const Record> records) noexcept {
		if (records.empty())
			return 0;
		std::unique_lock guard(mutex_);
		if (closing_) {
			add_locked(records.size());
			return 0;
		}
		const bool wake = !count_ && !pending_;
		const size_t accepted = std::min(records.size(), queue_.size() - count_);
		if (accepted) {
			size_t tail = head_ + count_;
			if (tail >= queue_.size())
				tail -= queue_.size();
			for (const auto& record : records.first(accepted)) {
				auto& slot = queue_[tail];
				slot.value = record;
				// A later overflow must not overtake already accepted activities.
				slot.missing_before = std::exchange(pending_, 0);
				if (++tail == queue_.size())
					tail = 0;
			}
			count_ += accepted;
		}
		if (accepted < records.size())
			note_loss(records.size() - accepted);
		guard.unlock();
		if (wake)
			ready_.notify_one();
		return accepted;
	}
	void lose(uint64_t count) noexcept {
		if (!count)
			return;
		std::unique_lock guard(mutex_);
		const bool wake = !count_ && !pending_;
		note_loss(count);
		guard.unlock();
		if (wake)
			ready_.notify_one();
	}
	uint64_t dropped() const noexcept { return add_loss(lost_.load(), destination_.dropped()); }
	const std::string& instance() const { return destination_.instance(); }

private:
	uint64_t observed_loss() const noexcept { return add_loss(dropped(), destination_.receipt_errors()); }
	void add_locked(uint64_t count) noexcept { lost_.store(add_loss(lost_.load(), count)); }
	void record_failure(uint64_t count) noexcept {
		if (count) {
			std::lock_guard guard(mutex_);
			add_locked(count);
		}
	}
	void note_loss(uint64_t count) noexcept {
		add_locked(count);
		if (!closing_)
			pending_ = add_loss(pending_, count);
	}
	void dispatch(Slot& slot) noexcept {
		if (slot.missing_before)
			destination_.gap(slot.missing_before, "provider_records_dropped");
		try {
			codec_(destination_, slot.value);
		} catch (...) {
			record_failure(1);
			destination_.gap(1, "provider_records_dropped");
		}
	}
	void run() noexcept {
		using Clock = std::chrono::steady_clock;
		auto due = Clock::time_point::max();
		constexpr auto interval = std::chrono::seconds(5);
		if (destination_.receipts())
			due = Clock::now() + interval;
		if constexpr (requires {
			              codec_.heartbeats();
			              codec_.heartbeat(destination_, observed_loss());
		              })
			try {
				if (codec_.heartbeats())
					due = Clock::now() + interval;
			} catch (...) {
				record_failure(1);
				destination_.gap(1, "provider_heartbeat_failed");
			}
		std::array<Slot, 16> batch;
		for (;;) {
			std::unique_lock lock(mutex_);
			auto ready = [&] { return closing_ || count_ || pending_; };
			if (due == Clock::time_point::max())
				ready_.wait(lock, ready);
			else
				ready_.wait_until(lock, due, ready);
			if (!closing_ && due != Clock::time_point::max() && Clock::now() >= due) {
				lock.unlock();
				if constexpr (requires {
					              codec_.heartbeats();
					              codec_.heartbeat(destination_, observed_loss());
				              }) {
					try {
						if (codec_.heartbeats())
							codec_.heartbeat(destination_, observed_loss());
					} catch (...) {
						record_failure(1);
						destination_.gap(1, "provider_heartbeat_failed");
					}
				}
				destination_.pulse();
				due = Clock::now() + interval;
				continue;
			}
			const size_t taken = std::min(batch.size(), count_);
			for (auto& item : std::span(batch).first(taken)) {
				item = queue_[head_];
				if (++head_ == queue_.size())
					head_ = 0;
			}
			count_ -= taken;
			const auto trailing = count_ ? 0 : std::exchange(pending_, 0);
			const bool done = closing_ && !count_;
			lock.unlock();
			for (auto& item : std::span(batch).first(taken))
				dispatch(item);
			if (trailing)
				destination_.gap(trailing, "provider_records_dropped");
			if (done)
				return;
		}
	}
	Publisher destination_;
	Codec codec_;
	std::vector<Slot> queue_;
	std::mutex mutex_;
	std::condition_variable ready_;
	size_t head_ = 0, count_ = 0;
	bool closing_ = false;
	uint64_t pending_ = 0;
	std::atomic<uint64_t> lost_{0};
	std::once_flag shutdown_;
	std::jthread worker_;
};
}  // namespace etrace::sdk
