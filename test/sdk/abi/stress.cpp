#include <dlfcn.h>
#include <etrace_analyze.h>
#include <fcntl.h>
#include <unistd.h>

#include <array>
#include <atomic>
#include <barrier>
#include <chrono>
#include <iostream>
#include <random>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace {
void check(bool ok) {
	if (!ok)
		throw std::runtime_error("invalid SDK lifetime or concurrent result");
}

class Library {
	void* handle;

public:
	explicit Library(const char* path) : handle(dlopen(path, RTLD_NOW | RTLD_LOCAL)) { check(handle); }
	~Library() { dlclose(handle); }
	Library(const Library&) = delete;
	template <typename Fn>
	Fn* load(const char* name) {
		auto* ptr = reinterpret_cast<Fn*>(dlsym(handle, name));
		check(ptr);
		return ptr;
	}
};

void exercise(const char* library, int fd, std::string& baseline) {
	Library lib(library);
	auto version = lib.load<decltype(et_abi_version)>("et_abi_version");
	auto context = lib.load<decltype(et_ctx_create_v1)>("et_ctx_create_v1");
	auto release = lib.load<decltype(et_ctx_release_v1)>("et_ctx_release_v1");
	auto create = lib.load<decltype(et_request_create_v1)>("et_request_create_v1");
	auto run = lib.load<decltype(et_analyze_fd_v1)>("et_analyze_fd_v1");
	auto cancel = lib.load<decltype(et_request_cancel_v1)>("et_request_cancel_v1");
	auto dispose = lib.load<decltype(et_request_release_v1)>("et_request_release_v1");
	auto free_buffer = lib.load<decltype(et_buffer_free_v1)>("et_buffer_free_v1");
	check(version() == ET_ANALYZE_ABI_V1);
	et_ctx* ctx = nullptr;
	et_config_v1 cfg{sizeof(cfg), 1, 0, 0, 12, 0};
	check(context(&cfg, &ctx) == ET_OK);
	const std::string json = R"({"schema":"etrace.analyze/v1","mode":"exact","input_kind":"archive"})";
	et_view view{reinterpret_cast<const uint8_t*>(json.data()), json.size()};
	auto single = [&] {
		et_request* req = nullptr;
		check(create(ctx, view, &req) == ET_OK);
		et_buffer buffer{};
		check(run(req, fd, &buffer) == ET_OK);
		std::string value(reinterpret_cast<const char*>(buffer.data), buffer.size);
		if (baseline.empty())
			baseline = value;
		check(baseline == value);
		free_buffer(&buffer);
		dispose(req);
	};
	single();
	std::array<et_request*, 100> requests{};
	std::array<int32_t, 100> results{};
	std::array<unsigned, 100> schedule{};
	std::mt19937 rng(20261230);
	for (size_t i = 0; i < requests.size(); ++i) {
		check(create(ctx, view, &requests[i]) == ET_OK);
		schedule[i] = rng() % 4;
		if (!schedule[i])
			cancel(requests[i]);
	}
	std::barrier start(101);
	std::vector<std::jthread> threads;
	threads.reserve(requests.size());
	std::atomic<unsigned> mismatched{};
	for (size_t i = 0; i < requests.size(); ++i)
		threads.emplace_back([&, i] {
			start.arrive_and_wait();
			et_buffer buffer{};
			auto code = run(requests[i], fd, &buffer);
			if (code == ET_OK) {
				if (!buffer.data || !schedule[i] ||
				    std::string_view(reinterpret_cast<const char*>(buffer.data), buffer.size) !=
				            baseline)
					++mismatched;
			} else if (buffer.data || buffer.size ||
			           (code != ET_BUSY && !(code == ET_CANCELLED && schedule[i] <= 1)))
				++mismatched;
			free_buffer(&buffer);
			results[i] = code;
		});
	start.arrive_and_wait();
	for (size_t i = 0; i < requests.size(); ++i)
		if (schedule[i] == 1) {
			cancel(requests[i]);
			cancel(requests[i]);
		}
	threads.clear();
	for (auto req : requests)
		dispose(req);
	check(!mismatched);
	single();
	release(ctx);
	std::array<int, 10> counts{};
	for (auto r : results)
		++counts.at(r);
	std::cout << "100 requests, completed=" << counts[ET_OK] << " cancelled=" << counts[ET_CANCELLED]
	          << " busy=" << counts[ET_BUSY] << "\n";
}
}  // namespace

int main(int argc, char** argv) try {
	if (argc != 3)
		return 2;
	int fd = open(argv[2], O_RDONLY | O_CLOEXEC);
	check(fd >= 0);
	std::string baseline;
	for (int cycle = 0; cycle < 3; ++cycle)
		exercise(argv[1], fd, baseline);
	check(lseek(fd, 0, SEEK_CUR) == 0);
	return close(fd) != 0;
} catch (const std::exception& e) {
	std::cerr << e.what() << "\n";
	return 1;
}
