#pragma once

#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include "etrace_analyze.h"

namespace etrace::analyze {
struct Error : std::runtime_error {
	explicit Error(int code) : std::runtime_error("eTrace error " + std::to_string(code)), code(code) {}
	int code;
};

inline void check(int code) {
	if (code != ET_OK)
		throw Error(code);
}

class Request {
	std::unique_ptr<et_request, decltype(&et_request_release_v1)> req{nullptr, et_request_release_v1};
	struct Buffer {
		et_buffer data{};
		~Buffer() { et_buffer_free_v1(&data); }
		std::string str() const { return {reinterpret_cast<const char*>(data.data), data.size}; }
	};
	static et_view view(std::string_view s) { return {reinterpret_cast<const uint8_t*>(s.data()), s.size()}; }

public:
	Request(et_ctx* ctx, std::string_view json) {
		et_request* raw = nullptr;
		check(et_request_create_v1(ctx, view(json), &raw));
		req.reset(raw);
	}
	void cancel() const noexcept { et_request_cancel_v1(req.get()); }
	std::string file(int fd) {
		Buffer b;
		check(et_analyze_fd_v1(req.get(), fd, &b.data));
		return b.str();
	}
	std::string bytes(std::string_view bytes) {
		Buffer b;
		check(et_analyze_bytes_v1(req.get(), view(bytes), &b.data));
		return b.str();
	}
};

class Analyzer {
	std::unique_ptr<et_ctx, decltype(&et_ctx_release_v1)> ctx{nullptr, et_ctx_release_v1};

public:
	explicit Analyzer(et_config_v1 cfg = {sizeof(et_config_v1), ET_ANALYZE_ABI_V1, 0, 0, 0, 0}) {
		et_ctx* raw = nullptr;
		check(et_ctx_create_v1(&cfg, &raw));
		ctx.reset(raw);
	}
	Request request(std::string_view options) const { return Request(ctx.get(), options); }
};
}  // namespace etrace::analyze
