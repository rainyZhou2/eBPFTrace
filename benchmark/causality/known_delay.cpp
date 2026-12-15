#include <algorithm>
#include <array>
#include <chrono>
#include <cmath>
#include <iostream>
#include <numeric>
#include <thread>

#include "query/calibration.h"

namespace {
using namespace std::chrono;
namespace v1 = etrace::causality::v1;

// Balance every position and predecessor twice, keeping calibration and holdout separate.
constexpr size_t samples_per_condition = 48;
std::array<uint64_t, 4> measure() {
	constexpr std::array delays{40ms, 40ms, 30ms, 15ms};
	std::array<std::array<uint64_t, samples_per_condition>, delays.size()> samples{};
	std::array<size_t, 4> order{0, 1, 2, 3};
	for (size_t i = 0; i < samples_per_condition; ++i) {
		for (auto k : order) {
			const auto start = steady_clock::now();
			std::this_thread::sleep_for(delays[k]);
			samples[k][i] = duration_cast<nanoseconds>(steady_clock::now() - start).count();
		}
		std::next_permutation(order.begin(), order.end());
	}
	std::array<uint64_t, delays.size()> result{};
	for (size_t i = 0; i < samples.size(); ++i) {
		std::ranges::sort(samples[i]);
		const auto mid = samples[i].size() / 2;
		result[i] = std::midpoint(samples[i][mid - 1], samples[i][mid]);
	}
	return result;
}

void stamp(v1::ClockStamp* t, uint64_t ns) {
	t->set_domain("elapsed");
	t->set_raw_ns(ns);
	t->set_normalized_ns(ns);
	t->set_uncertainty_ns(0);
	t->set_calibration_epoch(1);
}
}  // namespace

int main() {
	v1::WindowInput input;
	input.set_revision(1);
	input.set_tenant("local");
	input.set_job_id("controlled-delay");
	const auto [model_ns, baseline, training, observed] = measure();
	input.set_end_ns(model_ns + 1);
	auto& e = *input.add_events();
	e.set_job_id(input.job_id());
	e.set_host_id("local");
	e.set_provider("controlled-service");
	e.set_schema_version(1);
	e.mutable_id()->set_source_instance("timer");
	e.mutable_id()->set_sequence(1);
	*input.mutable_target() = e.id();
	e.mutable_execution()->set_kind(v1::RESOURCE_SERVICE);
	e.mutable_execution()->set_predecessors_complete(true);
	stamp(e.mutable_stamp(), 0);
	stamp(e.mutable_execution()->mutable_end(), model_ns);
	const std::string id(64, 'a');
	const etrace::query::Calibration record{id, 1, baseline, training, "timer", 1, 10000000};
	record.validate();
	const auto check = etrace::query::calibrated_model(input, id, {record});
	v1::Intervention change;
	*change.mutable_event() = input.target();
	change.set_reduction_ns(25000000);
	const auto prediction = etrace::causality::simulate(input, {change}, check);
	if (!prediction.has_benefit_ns() || observed >= baseline) {
		std::cerr << "Calibration or held-out intervention failed " << prediction.status()
		          << " model_ns=" << model_ns << " baseline_ns=" << baseline << " training_ns=" << training
		          << " held_out_ns=" << observed << '\n';
		return 1;
	}
	const auto actual = baseline - observed;
	const auto error = std::abs(static_cast<double>(prediction.benefit_ns()) / actual - 1);
	std::cout << "controlled_sleep median_samples=" << samples_per_condition << " baseline_ns=" << baseline
	          << " training_ns=" << training << " held_out_ns=" << observed
	          << " predicted_saving_ns=" << prediction.benefit_ns() << " measured_saving_ns=" << actual
	          << " relative_error=" << error << '\n';
	return error <= 0.10 ? 0 : 1;
}
