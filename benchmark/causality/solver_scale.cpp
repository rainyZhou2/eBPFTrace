#include <google/protobuf/arena.h>
#include <sys/resource.h>

#include <algorithm>
#include <charconv>
#include <chrono>
#include <iostream>
#include <string_view>
#include <vector>

#include "causality/engine.h"

namespace {
using namespace etrace::causality;
using Clock = std::chrono::steady_clock;

bool parse(std::string_view text, int& value, int minimum, int maximum) {
	const auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), value);
	return error == std::errc{} && end == text.data() + text.size() && minimum <= value && value <= maximum;
}

void stamp(v1::ClockStamp& stamp, int64_t ns) {
	stamp.set_domain("monotonic");
	stamp.set_raw_ns(ns);
	stamp.set_normalized_ns(ns);
	stamp.set_calibration_epoch(1);
	stamp.set_uncertainty_ns(0);
}

void populate(v1::WindowInput& input, int count) {
	input.set_tenant("bench");
	input.set_job_id("job");
	input.set_end_ns(count + 100);
	input.set_revision(1);
	input.mutable_events()->Reserve(count);
	for (int i = 0; i < count; ++i) {
		auto& event = *input.add_events();
		event.set_schema_version(1);
		event.set_job_id("job");
		event.set_host_id("host");
		event.set_provider("linux");
		event.mutable_id()->set_source_instance("agent");
		event.mutable_id()->set_sequence(i + 1);
		stamp(*event.mutable_stamp(), i + 1);
		if (i < count - 2) {
			event.mutable_transition()->set_next(v1::RUNNING);
			continue;
		}
		auto& fence = *event.add_resources();
		fence.set_kind("execution_fence");
		fence.set_scope("host");
		fence.set_opaque_id("batch");
		fence.set_generation(1);
		auto& work = *event.mutable_execution();
		work.set_kind(v1::RESOURCE_SERVICE);
		work.set_predecessors_complete(true);
		stamp(*work.mutable_end(), i + 2);
		if (i == count - 1) {
			auto& dep = *event.add_dependencies();
			dep.set_relation(v1::EXECUTION_ORDER);
			*dep.mutable_prerequisite() = input.events(i - 1).id();
			*dep.mutable_resource() = fence;
			*input.mutable_target() = event.id();
		}
	}
}

long peak_kib() {
	rusage usage{};
	if (getrusage(RUSAGE_SELF, &usage) < 0)
		return -1;
	return usage.ru_maxrss;
}

}  // namespace

int main(int argc, char** argv) {
	int count = 10000;
	int repetitions = 5;
	int page_size = 0;
	if (argc > 4 || (argc > 1 && !parse(argv[1], count, 2, 10000000)) ||
	    (argc > 2 && !parse(argv[2], repetitions, 1, 100)) || (argc > 3 && !parse(argv[3], page_size, 2, count))) {
		std::cerr << "usage: etrace_solver_benchmark [event_count 2..10000000] [runs 1..100] [page_size]\n";
		return 2;
	}
	if (!page_size)
		page_size = count > 1000000 ? 100000 : count;
	if (count % page_size != 0 || page_size > 1000000) {
		std::cerr << "page_size must divide event_count and cannot exceed 1000000\n";
		return 2;
	}
	const int pages = count / page_size;
	google::protobuf::Arena arena;
	auto* input = google::protobuf::Arena::Create<v1::WindowInput>(&arena);
	populate(*input, page_size);
	const long fixture_kib = peak_kib();
	const auto warmup = solve(*input);
	bool valid = fixture_kib >= 0;
	std::vector<int64_t> micros;
	std::cout << "rows=" << count << " page_size=" << page_size << " pages=" << pages
	          << " fixture_peak_kib=" << fixture_kib << " elapsed_us=";
	for (int i = 0; i < repetitions; ++i) {
		int64_t elapsed = 0;
		for (int page = 0; page < pages; ++page) {
			const uint64_t base = static_cast<uint64_t>(page) * page_size;
			if (pages > 1) {
				input->set_revision(page + 1);
				for (int row = 0; row < page_size; ++row)
					input->mutable_events(row)->mutable_id()->set_sequence(base + row + 1);
				input->mutable_target()->set_sequence(base + page_size);
				input->mutable_events(page_size - 1)
				        ->mutable_dependencies(0)
				        ->mutable_prerequisite()
				        ->set_sequence(base + page_size - 1);
			}
			const auto start = Clock::now();
			const auto output = solve(*input);
			elapsed += std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - start).count();
			valid &= (page || output.SerializeAsString() == warmup.SerializeAsString()) &&
			         output.graph_revision() == input->revision() && output.nodes_size() == 2 &&
			         output.edges_size() == 1 && output.edges(0).grade() == v1::SEMANTIC &&
			         output.edges(0).prerequisite().sequence() == base + page_size - 1 &&
			         output.critical_path().duration().lower_ns() == 2 &&
			         output.truncated() == (static_cast<size_t>(page_size) > SolveBudget{}.max_events) &&
			         output.truncated() != output.critical_path().duration().has_upper_ns();
		}
		micros.push_back(elapsed);
		std::cout << (i ? "," : "") << elapsed;
	}
	std::ranges::sort(micros);
	std::cout << " median_us=" << micros[micros.size() / 2] << " p95_us=" << micros[(95 * micros.size() - 1) / 100]
	          << " peak_kib=" << peak_kib() << " accepted=" << warmup.coverage().accepted_events()
	          << " edges=" << warmup.edges_size() << " status=" << warmup.status() << " verified=" << std::boolalpha
	          << valid << '\n';
	return valid ? 0 : 1;
}
