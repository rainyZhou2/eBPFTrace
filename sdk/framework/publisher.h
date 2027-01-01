#pragma once

#include <sys/un.h>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <map>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include <nlohmann/json.hpp>

namespace etrace::sdk {
using Json = nlohmann::json;
uint64_t unix_ns() noexcept;
uint64_t setting(const char* name);
Json sdk_document(const char* name, size_t limit, std::string fallback = {});
uint64_t json_uint(const Json& field);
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
public:
	explicit AsyncPublisher(const char* provider, size_t capacity = 4096, Codec codec = Codec{})
	    : destination_(provider, true), codec_(std::move(codec)), queue_(capacity), worker_([this] { run(); }) {}
	~AsyncPublisher() { finish(); }
	void finish() noexcept {
		if (!worker_.joinable())
			return;
		{
			std::lock_guard guard(mutex_);
			closing_ = true;
		}
		ready_.notify_one();
		worker_.join();
		if constexpr (requires { codec_.finish(destination_, dropped()); }) {
			try {
				codec_.finish(destination_, dropped());
			} catch (...) {
				++lost_;
				destination_.gap(1, "provider_finish_failed");
			}
		}
		destination_.pulse(true);
	}
	bool push(const Record& record) noexcept {
		std::lock_guard guard(mutex_);
		if (closing_ || count_ == queue_.size()) {
			lose(1);
			return false;
		}
		queue_[(head_ + count_) % queue_.size()] = record;
		++count_;
		ready_.notify_one();
		return true;
	}
	void lose(uint64_t count) noexcept {
		pending_.fetch_add(count);
		lost_.fetch_add(count);
	}
	uint64_t dropped() const noexcept { return lost_.load() + destination_.dropped(); }
	const std::string& instance() const { return destination_.instance(); }

private:
	void run() noexcept {
		using Clock = std::chrono::steady_clock;
		auto due = Clock::time_point::max();
		constexpr auto interval = std::chrono::seconds(5);
		if (destination_.receipts())
			due = Clock::now() + interval;
		if constexpr (requires {
			              codec_.heartbeats();
			              codec_.heartbeat(destination_, dropped());
		              })
			if (codec_.heartbeats())
				due = Clock::now() + interval;
		for (;;) {
			Record record{};
			bool done;
			{
				std::unique_lock lock(mutex_);
				auto ready = [&] { return closing_ || count_; };
				if (due == Clock::time_point::max())
					ready_.wait(lock, ready);
				else
					ready_.wait_until(lock, due, ready);
				if (!closing_ && due != Clock::time_point::max() && Clock::now() >= due) {
					lock.unlock();
					if constexpr (requires {
						              codec_.heartbeats();
						              codec_.heartbeat(destination_, dropped());
					              }) {
						try {
							if (codec_.heartbeats())
								codec_.heartbeat(destination_, dropped());
						} catch (...) {
							lose(1);
						}
					}
					destination_.pulse();
					due = Clock::now() + interval;
					continue;
				}
				done = !count_;
				if (!done) {
					record = queue_[head_];
					head_ = (head_ + 1) % queue_.size();
					--count_;
				}
			}
			if (auto n = pending_.exchange(0))
				destination_.gap(n, "provider_records_dropped");
			if (done)
				return;
			try {
				codec_(destination_, record);
			} catch (...) {
				lose(1);
			}
		}
	}
	Publisher destination_;
	Codec codec_;
	std::vector<Record> queue_;
	std::mutex mutex_;
	std::condition_variable ready_;
	size_t head_ = 0, count_ = 0;
	bool closing_ = false;
	std::atomic<uint64_t> lost_{0}, pending_{0};
	std::jthread worker_;
};
}  // namespace etrace::sdk
