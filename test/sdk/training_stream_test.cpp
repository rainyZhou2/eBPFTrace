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
	auto wrong_identity = nlohmann::json::parse(config);
	wrong_identity["phase"]["workload_phase"]["rank"] = 2;
	const auto stale = wrong_identity.dump();
	assert(!etrace_training_open_v1(stale.data(), stale.size()));
	constexpr unsigned producers_per_stream = 8;
	constexpr unsigned steps_per_producer = 2999;
	for (unsigned round = 0; round < 12; ++round) {
		auto* stream = etrace_training_open_v1(config.data(), config.size());
		assert(stream);
		assert(etrace_training_push_v2(stream, 1, 2, 1, 1) < 0);
		std::atomic<uint64_t> lost{0};
		{
			std::vector<std::jthread> producers;
			for (unsigned i = 0; i < producers_per_stream; ++i)
				producers.emplace_back([&] {
					for (unsigned step = 1; step <= steps_per_producer; ++step) {
						const auto rc = etrace_training_push_v2(stream, step, step, step + 1,
						                                        static_cast<int>(step % 2));
						assert(rc >= 0);
						if (!rc)
							++lost;
					}
				});
		}
		uint64_t results[5]{};
		const unsigned timeout_ms = round < 10 ? 1000 : 0;
		assert(!etrace_training_close_v1(stream, timeout_ms, results));
		assert(results[0] == lost);
		assert(results[1] > 0 && results[2] > 0);
		assert(results[0] + results[4] <= producers_per_stream * steps_per_producer);
		// The unreachable peer rejects every datagram, including gap messages.
		// Only overflowed or cancelled boundaries consume a sequence without an attempt.
		assert(results[3] == results[1] + results[0] + results[4]);
	}
}
