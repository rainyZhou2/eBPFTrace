// SPDX-License-Identifier: Apache-2.0
#include "training.h"
#include "publisher.h"

#include <unistd.h>
#include <algorithm>
#include <array>
#include <charconv>
#include <limits>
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
	uint64_t missing_after = 0;
};

using Decimal = std::array<char, std::numeric_limits<uint64_t>::digits10 + 1>;

std::string_view decimal(Decimal& digits, uint64_t value) {
	const auto [end, error] = std::to_chars(digits.data(), digits.data() + digits.size(), value);
	if (error != std::errc{})
		throw std::runtime_error("training number conversion failed");
	return {digits.data(), end};
}

void refresh_stamp(Json& stamp, uint64_t ns) {
	Decimal digits;
	const auto text = decimal(digits, ns);
	assign_json_text(stamp["raw_ns"], text);
	assign_json_text(stamp["normalized_ns"], text);
}

// The worker owns this scratch space. Each step still hashes the complete canonical training tuple.
class UnitToken {
public:
	explicit UnitToken(const Json& phase)
	    : suffix_(Json::array({0, 0, phase.at("parallel_group"), phase.at("rank")}).dump()) {
		suffix_.front() = ',';
		input_.reserve(1 + Decimal{}.size() + suffix_.size());
		if (phase.at("unit_key") != compute("0"))
			throw std::invalid_argument("invalid training unit key");
	}

	const std::string& compute(std::string_view step) {
		input_.assign(1, '[').append(step).append(suffix_);
		std::array<unsigned char, 32> digest{};
		if (!SHA256(reinterpret_cast<const unsigned char*>(input_.data()), input_.size(), digest.data()))
			throw std::runtime_error("training unit digest unavailable");
		static constexpr char digits[] = "0123456789abcdef";
		for (size_t i = 0; i < digest.size(); ++i) {
			token_[2 * i] = digits[digest[i] >> 4];
			token_[2 * i + 1] = digits[digest[i] & 15];
		}
		return token_;
	}

private:
	std::string suffix_, input_;
	std::string token_ = std::string(64, '0');
};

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
	      token_(phase_.at("workload_phase")),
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
		std::unique_lock guard(mutex_);
		if (closing_)
			return -1;
		if (size_ == queue_.size()) {
			// The producer was linearized after the tail. Earlier enqueues
			// must reach the wire before this gap consumes sequence numbers.
			++queue_[tail_ ? tail_ - 1 : queue_.size() - 1].missing_after;
			++overflow_;
			return 0;
		}
		queue_[tail_] = {step, begin, end, complete != 0};
		tail_ = next(tail_);
		++size_;
		if (size_ == wake_at_) {
			guard.unlock();
			ready_.notify_one();
		}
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
	size_t next(size_t index) const { return index + 1 == queue_.size() ? 0 : index + 1; }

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
		Decimal digits;
		const auto step = decimal(digits, record.step);
		assign_json_text(body["unit_key"], token_.compute(step));
		assign_json_text(body["global_step"], step);
		assign_json_text(body["phase"], record.completed_step ? "STEP" : "COLLECTIVE");
		refresh_stamp(phase_.at("stamp"), record.begin);
		refresh_stamp(body.at("end"), record.end);
		phases().send_stamped(phase_);
		if (record.completed_step && record.begin < record.end)
			send_latency(record);
	}

	void run() noexcept {
		auto pulse = endpoint_.receipts ? Clock::now() + 5s : Clock::time_point::max();
		bool active = false;
		uint64_t reported_overflow = 0;
		try {
			for (;;) {
				Boundary current{};
				uint64_t cancelled_overflow = 0;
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
						cancelled_overflow = overflow_ - reported_overflow;
						size_ = 0;
					}
					done = closing_ && !size_;
					if (size_) {
						current = queue_[head_];
						head_ = next(head_);
						--size_;
					}
				}
				if (done) {
					if (cancelled_overflow)
						phases().gap(cancelled_overflow, "workload_queue_overflow");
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
					if (current.missing_after) {
						phases().gap(current.missing_after, "workload_queue_overflow");
						reported_overflow += current.missing_after;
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
	UnitToken token_;
	std::vector<Boundary> queue_;
	const size_t batch_;
	std::mutex mutex_;
	std::condition_variable ready_;
	size_t head_ = 0, tail_ = 0, size_ = 0, wake_at_ = 0;
	bool closing_ = false;
	Clock::time_point deadline_{};
	uint64_t overflow_ = 0, failures_ = 0, cancelled_ = 0;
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
