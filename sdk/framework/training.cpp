// SPDX-License-Identifier: Apache-2.0
#include "training.h"
#include "publisher.h"

#include <unistd.h>
#include <algorithm>
#include <array>
#include <memory>
#include <optional>
#include <stdexcept>
#include <utility>

#if __has_include(<openssl/sha.h>)
#include <openssl/sha.h>
#else
// The one-shot OpenSSL 3 ABI is present in runtime-only training images.
extern "C" unsigned char* SHA256(const unsigned char* bytes, size_t length, unsigned char* digest);
#endif

namespace etrace::sdk {
namespace {
using Clock = std::chrono::steady_clock;
using namespace std::chrono_literals;

struct Boundary {
	uint64_t step, begin, end;
	bool completed_step;
};

std::string unit_suffix(const Json& phase) {
	auto suffix = Json::array({0, 0, phase.at("parallel_group"), phase.at("rank")}).dump();
	suffix.front() = ',';
	return suffix;
}

std::string unit_token(const std::string& step, const std::string& suffix) {
	const auto scope = "[" + step + suffix;
	std::array<unsigned char, 32> digest{};
	if (!SHA256(reinterpret_cast<const unsigned char*>(scope.data()), scope.size(), digest.data()))
		throw std::runtime_error("training unit digest unavailable");
	static constexpr char digits[] = "0123456789abcdef";
	std::string token(2 * digest.size(), '0');
	for (size_t i = 0; i < digest.size(); ++i) {
		token[2 * i] = digits[digest[i] >> 4];
		token[2 * i + 1] = digits[digest[i] & 15];
	}
	return token;
}

struct EndpointConfig {
	PublisherEndpoint endpoint;
	Json phase;
	Json observation;
	size_t capacity;
};

EndpointConfig read_config(std::string_view input) {
	if (input.empty() || input.size() > 16384)
		throw std::invalid_argument("invalid training configuration size");
	const auto doc = Json::parse(input, [](int depth, Json::parse_event_t, Json&) {
		if (depth > 8)
			throw std::invalid_argument("invalid training configuration nesting");
		return true;
	});
	EndpointConfig cfg{
	        {doc.at("path").get<std::string>(), doc.at("host").get<std::string>(), doc.at("job").get<std::string>(),
	         json_uint(doc.at("clock_error_ns")), doc.at("receipts").get<bool>()},
	        doc.at("phase"),
	        doc.at("observation"),
	        json_uint(doc.at("capacity"))};
	const auto& body = cfg.phase.at("workload_phase");
	if (cfg.capacity < 1 || cfg.capacity > 16384 || !body.at("end").is_object() ||
	    body.at("unit_key") != unit_token("0", unit_suffix(body)) ||
	    cfg.endpoint.clock_error_ns > INT64_MAX - unix_ns() || !cfg.phase.at("stamp").is_object() ||
	    !cfg.observation.at("observation").at("end").is_object())
		throw std::invalid_argument("invalid training template");
	return cfg;
}

// Both provider streams use the same FIFO, so STEP observations follow their phase.
class TrainingStream {
public:
	explicit TrainingStream(EndpointConfig cfg)
	    : pid_(getpid()),
	      endpoint_(std::move(cfg.endpoint)),
	      phase_(std::move(cfg.phase)),
	      observation_(std::move(cfg.observation)),
	      suffix_(unit_suffix(phase_.at("workload_phase"))),
	      queue_(cfg.capacity),
	      batch_(std::min<size_t>(32, std::max<size_t>(1, cfg.capacity / 4))),
	      worker_([this] { run(); }) {}

	TrainingStream(const TrainingStream&) = delete;
	TrainingStream& operator=(const TrainingStream&) = delete;

	~TrainingStream() {
		if (worker_.joinable())
			finish(0ms);
	}

	bool owner() const { return pid_ == getpid(); }

	int push(uint64_t step, uint64_t begin, uint64_t end, int complete) {
		if (!owner())
			return -2;
		if (!begin || end < begin || end > INT64_MAX - endpoint_.clock_error_ns ||
		    (complete != 0 && complete != 1))
			return -1;
		std::lock_guard guard(mutex_);
		if (closing_)
			return -1;
		if (size_ == queue_.size()) {
			++overflow_;
			++missing_;
			return 0;
		}
		queue_[(head_ + size_) % queue_.size()] = {step, begin, end, complete != 0};
		++size_;
		if (size_ == wake_at_)
			ready_.notify_one();
		return 1;
	}

	void finish(std::chrono::milliseconds timeout) {
		{
			std::lock_guard guard(mutex_);
			deadline_ = Clock::now() + timeout;
			closing_ = true;
		}
		ready_.notify_one();
		worker_.join();
		if (phases_)
			phases_->pulse(true);
		if (latency_)
			latency_->pulse(true);
	}

	void counters(uint64_t* output) const {
		output[0] = overflow_;
		output[1] = failures_;
		output[2] = output[3] = 0;
		output[4] = cancelled_;
		for (const auto* sender : {&phases_, &latency_}) {
			if (!*sender)
				continue;
			output[1] += (*sender)->dropped();
			output[2] += (*sender)->receipt_errors();
			output[3] += (*sender)->sequence();
		}
	}

private:
	Publisher& phases() {
		if (!phases_)
			phases_.emplace("etrace-workload", endpoint_, true);
		return *phases_;
	}

	void send_latency(const Boundary& record) {
		if (!latency_) {
			latency_.emplace("etrace-pytorch", endpoint_, true);
			observation_.erase("stamp");
		}
		auto& finish = observation_.at("observation").at("end");
		if (!observation_.contains("stamp")) {
			finish = latency_->stamp(record.end);
			observation_["stamp"] = latency_->stamp(record.begin);
		} else {
			// Bounds and clock uncertainty were checked before admission.
			auto& start = observation_.at("stamp");
			start["raw_ns"] = start["normalized_ns"] = record.begin;
			finish["raw_ns"] = finish["normalized_ns"] = record.end;
		}
		latency_->send_stamped(observation_);
	}

	void encode(const Boundary& record) {
		auto& body = phase_.at("workload_phase");
		auto step = std::to_string(record.step);
		body["unit_key"] = unit_token(step, suffix_);
		body["global_step"] = std::move(step);
		body["phase"] = record.completed_step ? "STEP" : "COLLECTIVE";
		auto& start = phase_.at("stamp");
		auto& finish = body.at("end");
		start["raw_ns"] = start["normalized_ns"] = std::to_string(record.begin);
		finish["raw_ns"] = finish["normalized_ns"] = std::to_string(record.end);
		phases().send_stamped(phase_);
		if (record.completed_step && record.begin < record.end)
			send_latency(record);
	}

	void run() noexcept {
		auto pulse = endpoint_.receipts ? Clock::now() + 5s : Clock::time_point::max();
		bool active = false;
		try {
			for (;;) {
				Boundary current{};
				uint64_t missing = 0;
				bool done = false;
				{
					std::unique_lock lock(mutex_);
					// Coalesce wakeups during a burst. Once idle, only the
					// first new boundary, heartbeat or shutdown wakes the worker.
					if (!closing_ && !size_) {
						wake_at_ = active ? batch_ : 1;
						const auto due = active ? std::min(pulse, Clock::now() + 2ms) : pulse;
						auto ready = [&] { return closing_ || size_ >= wake_at_; };
						if (due == Clock::time_point::max())
							ready_.wait(lock, ready);
						else
							ready_.wait_until(lock, due, ready);
						wake_at_ = 0;
					}
					if (closing_ && Clock::now() >= deadline_) {
						cancelled_ = size_;
						size_ = 0;
					}
					missing = std::exchange(missing_, 0);
					done = closing_ && !size_;
					if (size_) {
						current = queue_[head_];
						head_ = (head_ + 1) % queue_.size();
						--size_;
					}
				}
				if (missing)
					phases().gap(missing, "workload_queue_overflow");
				if (done) {
					if (cancelled_)
						phases().gap(cancelled_, "workload_shutdown_timeout");
					return;
				}
				if (Clock::now() >= pulse) {
					if (phases_)
						phases_->pulse();
					if (latency_)
						latency_->pulse();
					pulse = Clock::now() + 5s;
				}
				active = current.begin != 0;
				if (active) {
					try {
						encode(current);
					} catch (...) {
						++failures_;
						if (phases_)
							phases_->gap(1, "workload_encode_error");
					}
				}
			}
		} catch (...) {
			++failures_;
			{
				std::lock_guard guard(mutex_);
				closing_ = true;
				failures_ += size_;
			}
			if (phases_)
				phases_->gap(failures_, "workload_delivery_error");
		}
	}

	const pid_t pid_;
	PublisherEndpoint endpoint_;
	std::optional<Publisher> phases_, latency_;
	Json phase_, observation_;
	const std::string suffix_;
	std::vector<Boundary> queue_;
	const size_t batch_;
	std::mutex mutex_;
	std::condition_variable ready_;
	size_t head_ = 0, size_ = 0, wake_at_ = 0;
	bool closing_ = false;
	Clock::time_point deadline_{};
	uint64_t missing_ = 0, overflow_ = 0, failures_ = 0, cancelled_ = 0;
	std::jthread worker_;
};
}  // namespace
}  // namespace etrace::sdk

using etrace::sdk::TrainingStream;

extern "C" void* etrace_training_open_v1(const char* config, size_t length) noexcept {
	if (!config)
		return nullptr;
	try {
		return std::make_unique<TrainingStream>(etrace::sdk::read_config({config, length})).release();
	} catch (...) {
		return nullptr;
	}
}

extern "C" int etrace_training_push_v2(void* handle, uint64_t step, uint64_t begin, uint64_t end,
                                       int completed_step) noexcept {
	try {
		return handle ? static_cast<TrainingStream*>(handle)->push(step, begin, end, completed_step) : -1;
	} catch (...) {
		return -1;
	}
}

extern "C" int etrace_training_close_v1(void* handle, unsigned timeout_ms, uint64_t* counters) noexcept {
	auto* stream = static_cast<TrainingStream*>(handle);
	if (!stream || !stream->owner() || !counters || timeout_ms > 300000)
		return -1;
	try {
		std::unique_ptr<TrainingStream> owned(stream);
		owned->finish(std::chrono::milliseconds(timeout_ms));
		owned->counters(counters);
		return 0;
	} catch (...) {
		return -1;
	}
}
