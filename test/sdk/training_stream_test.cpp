// SPDX-License-Identifier: Apache-2.0
#include "training.h"

#include <atomic>
#include <cassert>
#include <cstdint>
#include <string>
#include <thread>
#include <vector>

#include <nlohmann/json.hpp>

namespace {
// Reserve an unreachable destination without depending on an Agent or shared filesystem.
std::string configuration() {
	const auto socket_path = "/proc/self/fd/invalid-training-socket";
	auto phase = nlohmann::json{{"stamp", nlohmann::json::object()},
	                            {"workload_phase",
	                             {{"rank", 1},
	                              {"parallel_group", "world"},
	                              {"unit_key", "31eaf3b8a8f8fe8277c15221aead3e0a36aa4f6606d98a458235fc0b4c43156c"},
	                              {"end", nlohmann::json::object()}}}};
	return nlohmann::json{{"path", socket_path},
	                      {"job", "job"},
	                      {"host", "node"},
	                      {"clock_error_ns", 999},
	                      {"receipts", true},
	                      {"capacity", 64},
	                      {"phase", phase},
	                      {"observation", {{"observation", {{"kind", "STEP"}, {"end", nlohmann::json::object()}}}}}}
	        .dump();
}
}  // namespace

int main() {
	const std::string config = configuration();
	assert(!etrace_training_open_v1(config.data(), config.size() - 1));
	for (unsigned round = 0; round < 10; ++round) {
		auto* stream = etrace_training_open_v1(config.data(), config.size());
		assert(stream);
		assert(etrace_training_push_v2(stream, 1, 2, 1, 1) < 0);
		std::atomic<uint64_t> lost{0};
		{
			std::vector<std::jthread> producers;
			for (int i = 0; i < 8; ++i)
				producers.emplace_back([&] {
					for (unsigned step = 1; step < 3000; ++step) {
						const auto rc = etrace_training_push_v2(stream, step, step, step + 1,
						                                        static_cast<int>(step % 2));
						assert(rc >= 0);
						if (!rc)
							++lost;
					}
				});
		}
		uint64_t results[5]{};
		assert(!etrace_training_close_v1(stream, 1000, results));
		assert(results[0] == lost);
		assert(results[1] > 0 && results[2] > 0);
	}
}
