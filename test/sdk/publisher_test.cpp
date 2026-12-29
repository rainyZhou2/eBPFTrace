#include "publisher.h"

#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>
#include <cassert>
#include <cstdlib>
#include <cstring>
#include <fstream>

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
