#include <algorithm>
#include <array>
#include <charconv>
#include <chrono>
#include <cmath>
#include <future>
#include <iostream>
#include <mutex>
#include <numeric>
#include <string_view>
#include <thread>

#include "query/calibration.h"

namespace {
using namespace std::chrono;
namespace v1 = etrace::causality::v1;

constexpr size_t samples_per_condition = 48;
constexpr auto holdout_reduction = 25ms;

uint64_t time_service(milliseconds delay, bool lock) {
	std::timed_mutex mutex;
	if (!lock) {
		const auto start = steady_clock::now();
		std::this_thread::sleep_for(delay);
		return duration_cast<nanoseconds>(steady_clock::now() - start).count();
	}
	std::promise<void> waiting;
	auto ready = waiting.get_future();
	std::unique_lock owner(mutex);
	uint64_t elapsed = 0;
	std::jthread waiter([&] {
		const auto start = steady_clock::now();
		waiting.set_value();
		std::unique_lock acquired(mutex, 2s);
		if (acquired.owns_lock())
			elapsed = duration_cast<nanoseconds>(steady_clock::now() - start).count();
	});
	if (ready.wait_for(2s) != std::future_status::ready)
		throw std::runtime_error("waiter did not start");
	std::this_thread::sleep_for(delay);
	owner.unlock();
	waiter.join();
	if (!elapsed)
		throw std::runtime_error("mutex timeout");
	return elapsed;
}

using Samples = std::array<uint64_t, samples_per_condition>;

uint64_t median(Samples samples) {
	std::ranges::sort(samples);
	const auto mid = samples.size() / 2;
	return std::midpoint(samples[mid - 1], samples[mid]);
}

std::array<Samples, 4> measure(bool lock) {
	constexpr std::array delays{40ms, 40ms, 30ms, 15ms};
	std::array<Samples, delays.size()> samples{};
	std::array<size_t, 4> order{0, 1, 2, 3};
	for (size_t i = 0; i < samples_per_condition; ++i) {
		for (auto k : order)
			samples[k][i] = time_service(delays[k], lock);
		std::next_permutation(order.begin(), order.end());
	}
	return samples;
}

void stamp(v1::ClockStamp* t, uint64_t ns) {
	t->set_domain("elapsed");
	t->set_raw_ns(ns);
	t->set_normalized_ns(ns);
	t->set_uncertainty_ns(0);
	t->set_calibration_epoch(1);
}

uint64_t predict(const std::string& name, uint64_t model_ns, uint64_t baseline, uint64_t training,
                 uint64_t training_reduction, uint64_t reduction) {
	v1::WindowInput input;
	input.set_revision(1);
	input.set_tenant("local");
	input.set_job_id(name);
	input.set_end_ns(model_ns + 1);
	auto& e = *input.add_events();
	e.set_job_id(input.job_id());
	e.set_host_id("local");
	e.set_provider("controlled-service");
	e.set_schema_version(1);
	e.mutable_id()->set_source_instance(name);
	e.mutable_id()->set_sequence(1);
	*input.mutable_target() = e.id();
	e.mutable_execution()->set_kind(v1::RESOURCE_SERVICE);
	e.mutable_execution()->set_predecessors_complete(true);
	if (name != "timer") {
		auto* resource = e.add_resources();
		resource->set_kind(name == "quota" ? "cfs_rq_throttle" : "lock");
		resource->set_scope("local");
		resource->set_opaque_id(name);
		resource->set_generation(1);
	}
	stamp(e.mutable_stamp(), 0);
	stamp(e.mutable_execution()->mutable_end(), model_ns);
	const std::string id(64, 'a');
	const etrace::query::Calibration record{id, 1, baseline, training, name, 1, training_reduction};
	record.validate();
	const auto check = etrace::query::calibrated_model(input, id, {record});
	v1::Intervention change;
	*change.mutable_event() = input.target();
	change.set_reduction_ns(reduction);
	if (etrace::causality::simulate(input, {change}, false).has_benefit_ns())
		throw std::runtime_error("uncalibrated saving");
	const auto prediction = etrace::causality::simulate(input, {change}, check);
	if (!prediction.has_benefit_ns())
		throw std::runtime_error(name + " prediction withheld: " + prediction.status());
	return prediction.benefit_ns();
}

bool evaluate(bool lock) {
	const std::string name = lock ? "mutex" : "timer";
	const auto samples = measure(lock);
	const auto model = median(samples[0]);
	const auto baseline = median(samples[1]);
	const auto training = median(samples[2]);
	const auto prediction = predict(name, model, baseline, training, 10000000,
	                                duration_cast<nanoseconds>(holdout_reduction).count());
	const auto observed = median(samples[3]);
	const auto actual = static_cast<double>(baseline) - observed;
	const auto error = std::abs(prediction - actual);
	const auto noise = std::abs(static_cast<double>(baseline) - model);
	std::cout << "controlled_" << (lock ? "mutex" : "sleep") << " median_samples=" << samples_per_condition
	          << " baseline_ns=" << baseline << " training_ns=" << training << " held_out_ns=" << observed
	          << " predicted_saving_ns=" << prediction << " measured_saving_ns=" << actual
	          << " absolute_error_ns=" << error << " noise_ns=" << noise;
	if (actual <= noise) {
		std::cout << " inconclusive=1\n";
		return false;
	}
	std::cout << " relative_error=" << error / actual << '\n';
	return error / actual <= 0.10;
}

uint64_t duration_arg(std::string_view value) {
	uint64_t ns{};
	const auto end = value.data() + value.size();
	const auto [next, status] = std::from_chars(value.data(), end, ns);
	if (status != std::errc{} || next != end || !ns || ns > 10000000000ULL)
		throw std::invalid_argument("invalid duration");
	return ns;
}
}  // namespace

int main(int argc, char** argv) try {
	if (argc == 7 && std::string_view(argv[1]) == "--quota") {
		std::cout << predict("quota", duration_arg(argv[2]), duration_arg(argv[3]), duration_arg(argv[4]),
		                     duration_arg(argv[5]), duration_arg(argv[6]))
		          << '\n';
		return 0;
	}
	if (argc != 1)
		throw std::invalid_argument(
		        "expected --quota MODEL BASELINE TRAINING TRAIN_REDUCTION HOLDOUT_REDUCTION");
	const bool timer = evaluate(false);
	return evaluate(true) && timer ? 0 : 1;
} catch (const std::exception& error) {
	std::cerr << error.what() << '\n';
	return 1;
}
