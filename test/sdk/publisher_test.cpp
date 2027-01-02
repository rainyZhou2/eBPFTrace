#include "publisher.h"

#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>
#include <array>
#include <cassert>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <semaphore>
#include <stdexcept>

using namespace etrace::sdk;

namespace {
struct Receiver {
	int fd = socket(AF_UNIX, SOCK_DGRAM | SOCK_CLOEXEC | SOCK_NONBLOCK, 0);
	~Receiver() { close(fd); }

	Json next(bool receipt) const {
		pollfd p{fd, POLLIN, 0};
		assert(poll(&p, 1, 8000) == 1);
		char data[4096];
		const auto n = recv(fd, data, sizeof(data), 0);
		assert(n > 0);
		std::string_view value(data, n);
		assert(value.starts_with("ETRACE/1 ") == receipt);
		return Json::parse(value.substr(receipt ? 9 : 0));
	}
};

struct Codec {
	void operator()(Publisher& publisher, unsigned value) const {
		assert(publisher.send({{"value", value}}, unix_ns()));
	}
};
struct Paused {
	std::binary_semaphore& started;
	std::binary_semaphore& proceed;

	void operator()(Publisher& publisher, unsigned value) const {
		if (!value) {
			started.release();
			assert(proceed.try_acquire_for(std::chrono::seconds(5)));
		}
		if (value == 7)
			throw std::runtime_error("codec failure");
		assert(publisher.send({{"value", value}}, unix_ns()));
	}
};

void preserves_loss_position(const Receiver& receiver) {
	std::binary_semaphore started(0), proceed(0);
	AsyncPublisher<unsigned, Paused> q("etrace-cupti", 2, Paused{started, proceed});
	assert(receiver.next(true)["last"] == 0);
	assert(q.push(0));
	assert(started.try_acquire_for(std::chrono::seconds(5)));
	assert(q.push(1));
	q.lose(2);
	assert(q.push(2));
	assert(!q.push(3));
	proceed.release();
	q.finish();
	assert(q.dropped() == 3);
	assert(receiver.next(false)["value"] == 0);
	assert(receiver.next(false)["value"] == 1);
	auto gap = receiver.next(false).at("gap");
	assert(gap["first_missing"] == 3 && gap["last_missing"] == 4);
	assert(receiver.next(false)["value"] == 2);
	gap = receiver.next(false).at("gap");
	assert(gap["first_missing"] == 7 && gap["last_missing"] == 7);
	const auto receipt = receiver.next(true);
	assert(receipt["last"] == 8 && receipt["sent"] == 5 && receipt["dropped"] == 3 && receipt["closed"] == true);
}
void batch_admission_and_shutdown(const Receiver& receiver) {
	std::binary_semaphore started(0), proceed(0);
	AsyncPublisher<unsigned, Paused> q("etrace-cupti", 3, Paused{started, proceed});
	assert(receiver.next(true)["last"] == 0);
	assert(q.push(0));
	assert(started.try_acquire_for(std::chrono::seconds(5)));
	assert(q.push_batch({}) == 0);
	constexpr std::array<unsigned, 5> batch{3, 7, 8, 9, 10};
	assert(q.push_batch(batch) == 3);
	std::jthread a([&] { q.finish(); });
	std::jthread b([&] { q.finish(); });
	proceed.release();
	a.join();
	b.join();
	assert(q.dropped() == 3);
	assert(receiver.next(false)["value"] == 0);
	assert(receiver.next(false)["value"] == 3);
	auto gap = receiver.next(false).at("gap");
	assert(gap["first_missing"] == 3 && gap["last_missing"] == 3);
	assert(receiver.next(false)["value"] == 8);
	gap = receiver.next(false).at("gap");
	assert(gap["first_missing"] == 6 && gap["last_missing"] == 7);
	const auto receipt = receiver.next(true);
	assert(receipt["last"] == 8 && receipt["closed"] == true && receipt["dropped"] == 3 && receipt["sent"] == 5);
	assert(!q.push(99) && q.dropped() == 4);
}

void verify_envelope(const Receiver& receiver) {
	Publisher p("provider", PublisherEndpoint{std::getenv("ETRACE_FACT_SOCKET"), "node", "job", 5, false}, false,
	            "instance");
	const std::string key({'a', '\\', 'b', '\0', 'c'});
	const auto resource = identity("cuda_command", key, 0, "scope");
	assert(resource == Json({{"kind", "cuda_command"},
	                         {"opaque_id", "YVxiAGM="},
	                         {"scope", "scope"},
	                         {"generation", 0},
	                         {"partial", true}}));
	auto time = p.stamp(100, "unix_proxy", 42);
	assert(time == Json({{"raw_ns", 100},
	                     {"normalized_ns", 100},
	                     {"uncertainty_ns", 42},
	                     {"domain", "unix_proxy"},
	                     {"calibration_epoch", 1}}));
	assert(p.send({{"resources", Json::array({resource})}, {"stamp", time}}, 1));
	auto event = receiver.next(false);
	assert(event["stamp"] == time && event.at("resources").front() == resource);
	assert(!p.send({{"value", 1}}, UINT64_MAX));
	assert(p.dropped() == 1);
}
void loss_overflow_cannot_seal(const Receiver& receiver) {
	AsyncPublisher<unsigned, Codec> q("etrace-cupti", 0);
	assert(receiver.next(true)["last"] == 0);
	q.lose(UINT64_MAX);
	q.lose(5);
	q.finish();
	assert(q.dropped() == UINT64_MAX);
	pollfd p{receiver.fd, POLLIN, 0};
	assert(poll(&p, 1, 0) == 0);
}
}  // namespace

int main() {
	Receiver receiver;
	auto* path = std::getenv("ETRACE_FACT_SOCKET");
	sockaddr_un addr{};
	addr.sun_family = AF_UNIX;
	assert(path && std::strlen(path) < sizeof(addr.sun_path));
	std::memcpy(addr.sun_path, path, std::strlen(path) + 1);
	assert(bind(receiver.fd, reinterpret_cast<const sockaddr*>(&addr), sizeof(addr)) == 0);
	std::ofstream(std::string(path) + ".capabilities") << R"({"stream_receipts":1})";

	preserves_loss_position(receiver);
	batch_admission_and_shutdown(receiver);
	verify_envelope(receiver);
	loss_overflow_cannot_seal(receiver);
	AsyncPublisher<unsigned, Codec> queue("etrace-nccl", 4);
	auto opened = receiver.next(true);
	assert(opened["source"] == queue.instance() && opened["last"] == 0 && opened["closed"] == false);
	auto quiet = receiver.next(true);
	assert(quiet["pulse"] > opened["pulse"] && quiet["sent"] == 0 && quiet["closed"] == false);
	{
		std::vector<std::jthread> producers;
		for (unsigned i = 0; i < 4; ++i)
			producers.emplace_back([&queue, i] { assert(queue.push(i)); });
	}
	queue.finish();
	queue.finish();
	assert(queue.dropped() == 0);
	unsigned seen = 0;
	for (unsigned i = 1; i <= 4; ++i) {
		auto event = receiver.next(false);
		assert(event["id"]["sequence"] == i && event["id"]["source_instance"] == queue.instance());
		const auto value = event.at("value").get<unsigned>();
		assert(value < 4);
		seen |= 1u << value;
	}
	assert(seen == 15);
	auto end = receiver.next(true);
	assert(end["closed"] == true && end["first"] == 1 && end["last"] == 4 && end["sent"] == 4 &&
	       end["watermark"] == 4 && end["dropped"] == 0);
	assert(!queue.push(5));
	pollfd p{receiver.fd, POLLIN, 0};
	assert(poll(&p, 1, 0) == 0);
}
