#include <google/protobuf/arena.h>
#include <sys/resource.h>

#include <algorithm>
#include <charconv>
#include <chrono>
#include <iostream>
#include <string_view>
#include <vector>

#include "causality/engine.h"
#include "causality/incremental.h"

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

struct Workload {
	v1::WindowInput input;
	std::vector<int> depth;
	int edges = 0;
	Workload() {
		input.set_tenant("bench");
		input.set_job_id("job");
		input.set_revision(1);
		input.set_begin_ns(10);
		input.set_end_ns(1000000);
	}

	int add(const std::vector<int>& parents = {}) {
		auto& e = *input.add_events();
		e.set_job_id("job");
		e.set_host_id("host");
		e.set_provider("linux");
		e.set_schema_version(1);
		auto index = static_cast<int>(depth.size());
		e.mutable_id()->set_source_instance("work");
		e.mutable_id()->set_sequence(index + 1);
		int length = 1;
		auto* r = e.add_resources();
		r->set_kind("execution_fence");
		r->set_scope("host");
		r->set_opaque_id("hot");
		r->set_generation(1);
		for (int prior : parents) {
			auto* dep = e.add_dependencies();
			*dep->mutable_resource() = *r;
			*dep->mutable_prerequisite() = input.events(prior).id();
			dep->set_relation(v1::EXECUTION_ORDER);
			length = std::max(length, depth.at(prior) + 1);
			++edges;
		}
		depth.push_back(length);
		stamp(*e.mutable_stamp(), 10 + index);
		e.mutable_execution()->set_predecessors_complete(true);
		e.mutable_execution()->set_kind(v1::RESOURCE_SERVICE);
		stamp(*e.mutable_execution()->mutable_end(), 11 + index);
		*input.mutable_target() = e.id();
		return index;
	}
};

bool verify_graph(std::string_view name, Workload& work) {
	auto& input = work.input;
	IncrementalSolver cache;
	auto start = Clock::now();
	const auto cold = cache.solve(input);
	auto middle = Clock::now();
	const auto warm = cache.solve(input);
	auto finish = Clock::now();
	auto reuse = cache.reused_nodes();
	auto same = [&](const auto& a, const auto& b) { return a.SerializeAsString() == b.SerializeAsString(); };
	bool ok = same(cold, warm) && reuse > 0 && cold.status() == "COMPLETE" && cold.edges_size() == work.edges &&
	          cold.critical_path().duration().lower_ns() == static_cast<uint64_t>(work.depth.back()) &&
	          cold.critical_path().duration().upper_ns() == static_cast<uint64_t>(work.depth.back());
	std::reverse(input.mutable_events()->begin(), input.mutable_events()->end());
	ok &= same(cold, solve(input)) && same(cold, cache.solve(input)) && cache.reused_nodes() > 0;
	*input.add_events() = input.events(0);
	auto duplicated = cache.solve(input);
	ok &= duplicated.coverage().duplicate_events() == 1 && same(duplicated, solve(input)) &&
	      same(duplicated.critical_path(), cold.critical_path());
	input.mutable_events()->RemoveLast();
	ok &= same(cold, cache.solve(input));
	input.set_revision(2);
	auto& late = *input.mutable_events(0);
	stamp(*late.mutable_execution()->mutable_end(), late.stamp().raw_ns() + 2);
	auto revised = cache.solve(input);
	ok &= same(revised, solve(input)) &&
	      revised.critical_path().duration().upper_ns() == static_cast<uint64_t>(work.depth.back() + 1);
	auto us = [](auto interval) { return std::chrono::duration_cast<std::chrono::microseconds>(interval).count(); };
	std::cout << "shape=" << name << " events=" << input.events_size() << " edges=" << work.edges
	          << " bytes=" << input.ByteSizeLong() << " reused=" << reuse << " cold_us=" << us(middle - start)
	          << " warm_us=" << us(finish - middle) << " expected_ns=" << work.depth.back()
	          << " observed_ns=" << cold.critical_path().duration().lower_ns() << " verified=" << ok << '\n';
	return ok;
}

bool shapes() {
	Workload fan;
	auto root = fan.add();
	std::vector<int> branches;
	for (int i = 0; i < 32; ++i) {
		std::vector<int> leaves;
		for (int j = 0; j < 32; ++j)
			leaves.push_back(fan.add({root}));
		branches.push_back(fan.add(leaves));
	}
	fan.add(branches);
	bool ok = verify_graph("fan-out-in", fan);
	Workload diamond;
	int join = diamond.add();
	for (int i = 0; i < 48; ++i) {
		int left = diamond.add({join});
		int right = diamond.add({join});
		join = diamond.add({left, right});
	}
	ok &= verify_graph("diamonds", diamond);
	Workload hot;
	int prev = hot.add();
	for (int i = 0; i < 1023; ++i)
		prev = hot.add({prev});
	ok &= verify_graph("hot-chain", hot);
	auto* context = hot.input.add_lifecycle_context();
	*context = hot.input.events(0);
	context->mutable_id()->set_source_instance("life");
	stamp(*context->mutable_stamp(), 5);
	context->mutable_lifecycle()->set_action(v1::ResourceLifecycle::DESTROY);
	*context->mutable_lifecycle()->mutable_resource() = context->resources(0);
	const auto invalid = solve(hot.input);
	ok &= invalid.edges_size() == 1 && invalid.edges(0).grade() == v1::UNKNOWN_EVIDENCE;
	std::cout << "cross_window=" << (invalid.edges_size() == 1 && invalid.edges(0).grade() == v1::UNKNOWN_EVIDENCE)
	          << '\n';
	return ok;
}

bool limits() {
	SolveBudget budget;
	bool ok = true;
	auto check = [&](const auto& input, std::string_view label, size_t expected_edges,
	                 std::string_view reason = {}) {
		auto out = solve(input, budget);
		const bool complete = reason.empty();
		const bool coverage =
		        complete ? out.status() == "COMPLETE" &&
		                           out.coverage().accepted_events() == static_cast<size_t>(input.events_size())
		                 : out.status() == "PARTIAL" &&
		                           std::ranges::any_of(out.boundaries(),
		                                               [&](const auto& b) { return b.reason() == reason; });
		const bool valid = coverage && out.truncated() != complete &&
		                   out.critical_path().duration().has_upper_ns() == complete &&
		                   static_cast<size_t>(out.edges_size()) == expected_edges &&
		                   out.SerializeAsString() == solve(input, budget).SerializeAsString();
		std::cout << "limit=" << label << " events=" << input.events_size() << " edges=" << out.edges_size()
		          << " status=" << out.status() << " accepted=" << out.coverage().accepted_events()
		          << " bytes=" << input.ByteSizeLong() << " truncated=" << out.truncated()
		          << " verified=" << valid << '\n';
		ok &= valid;
	};
	{
		v1::WindowInput sparse;
		populate(sparse, static_cast<int>(budget.max_events));
		check(sparse, "events", 1);
		auto* extra = sparse.add_events();
		*extra = sparse.events(0);
		extra->mutable_id()->set_source_instance("other");
		check(sparse, "events+1", 1, "input_budget_exhausted");
	}
	{
		// Isolate the edge budget from the independent serialized result cap.
		budget.max_result_bytes = 128U << 20;
		Workload dense;
		dense.add();
		while (static_cast<size_t>(dense.edges) < budget.max_edges) {
			const auto n = dense.input.events_size();
			const int width = std::min({n, 64, static_cast<int>(budget.max_edges) - dense.edges});
			std::vector<int> parents;
			for (int i = 0; i < width; ++i)
				parents.push_back(n - 1 - i);
			dense.add(parents);
		}
		check(dense.input, "edges", budget.max_edges);
		dense.add({dense.input.events_size() - 1});
		check(dense.input, "edges+1", budget.max_edges, "edge_budget_exhausted");
	}
	budget = {};
	v1::WindowInput bytes;
	populate(bytes, 2);
	size_t used = bytes.events(0).ByteSizeLong() + bytes.events(1).ByteSizeLong();
	// Fill a window using valid payloads with room for a final byte adjustment.
	while (used < budget.max_input_bytes) {
		auto* event = bytes.add_events();
		*event = bytes.events(0);
		event->clear_resources();
		event->mutable_id()->set_source_instance("filler");
		event->mutable_id()->set_sequence(bytes.events_size() - 2);
		auto* tr = event->mutable_transition();
		tr->set_next(v1::RUNNING);
		auto remaining = budget.max_input_bytes - used;
		for (int i = 0; i < 30 && event->ByteSizeLong() + 600 < remaining; ++i) {
			auto* r = event->add_resources();
			r->set_kind("context");
			r->set_scope("host");
			r->set_generation(1);
			r->set_opaque_id(std::string(200, 'x') + std::to_string(i));
		}
		if (remaining <= event->ByteSizeLong() + 600) {
			size_t pad = remaining - event->ByteSizeLong();
			if (pad < 4 || pad > 600)
				return false;
			tr->set_reason(std::string(pad - 4, 'f'));
			while (event->ByteSizeLong() < remaining)
				tr->mutable_reason()->push_back('f');
			if (event->ByteSizeLong() != remaining)
				return false;
		}
		used += event->ByteSizeLong();
	}
	check(bytes, "bytes", 1);
	bytes.mutable_events(bytes.events_size() - 1)->mutable_transition()->mutable_reason()->push_back('x');
	check(bytes, "bytes+1", 1, "input_budget_exhausted");
	return ok;
}

long peak_kib() {
	rusage usage{};
	if (getrusage(RUSAGE_SELF, &usage) < 0)
		return -1;
	return usage.ru_maxrss;
}

}  // namespace

int main(int argc, char** argv) {
	if (argc == 2 && std::string_view(argv[1]) == "--matrix") {
		bool verified = shapes();
		verified &= limits();
		std::cout << "matrix_peak_kib=" << peak_kib() << " verified=" << verified << '\n';
		return verified ? 0 : 1;
	}
	int count = 10000;
	int repetitions = 5;
	int page_size = 0;
	if (argc > 4 || (argc > 1 && !parse(argv[1], count, 2, 10000000)) ||
	    (argc > 2 && !parse(argv[2], repetitions, 1, 100)) || (argc > 3 && !parse(argv[3], page_size, 2, count))) {
		std::cerr << "usage: etrace_solver_benchmark --matrix | [event_count 2..10000000] [runs 1..100] "
		             "[page_size]\n";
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
	          << " input_bytes=" << input->ByteSizeLong() << " fixture_peak_kib=" << fixture_kib << " elapsed_us=";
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
	          << " p99_us=" << micros[(99 * micros.size() - 1) / 100] << " peak_kib=" << peak_kib()
	          << " accepted=" << warmup.coverage().accepted_events() << " edges=" << warmup.edges_size()
	          << " status=" << warmup.status() << " verified=" << std::boolalpha << valid << '\n';
	return valid ? 0 : 1;
}
