#include <etrace_analyze.h>
#include <fcntl.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>

#define CHECK(x)                                                                        \
	do {                                                                            \
		if (!(x)) {                                                             \
			fprintf(stderr, "ABI assertion failed at line %d\n", __LINE__); \
			return 1;                                                       \
		}                                                                       \
	} while (0)

static const char options[] = "{\"schema\":\"etrace.analyze/v1\",\"mode\":\"exact\",\"input_kind\":\"archive\"}";

int main(int argc, char** argv) {
	CHECK(argc == 2);
	int fd = open(argv[1], O_RDONLY);
	CHECK(fd >= 0);
	CHECK(et_abi_version() == 1);
	et_config_v1 cfg = {sizeof(cfg), ET_ANALYZE_ABI_V1, 0, 0, 1, 1};
	et_ctx* ctx = NULL;
	CHECK(et_ctx_create_v1(&cfg, &ctx) == ET_INVALID && !ctx);
	cfg.reserved = 0;
	cfg.abi_version++;
	CHECK(et_ctx_create_v1(&cfg, &ctx) == ET_UNSUPPORTED);
	cfg.abi_version--;
	cfg.struct_size = 8;
	CHECK(et_ctx_create_v1(&cfg, &ctx) == ET_OK);
	et_request* req = NULL;
	const char* invalid[] = {"1", "\"01\"", "\"18446744073709551616\"", "\"+1\"", "null"};
	for (size_t i = 0; i < sizeof(invalid) / sizeof(*invalid); ++i) {
		char input[256];
		snprintf(input, sizeof(input),
		         "{\"schema\":\"etrace.analyze/"
		         "v1\",\"input_kind\":\"archive\",\"mode\":\"derive\",\"target\":{\"source_instance\":\"a\","
		         "\"sequence\":%s}}",
		         invalid[i]);
		et_view options_view = {(const uint8_t*)input, strlen(input)};
		CHECK(et_request_create_v1(ctx, options_view, &req) == ET_INVALID && !req);
	}
	et_buffer result = {NULL, 0};
	et_view json = {(const uint8_t*)options, sizeof(options) - 1};
	CHECK(et_request_create_v1(ctx, json, &req) == ET_OK);
	et_request_cancel_v1(req);
	et_request_cancel_v1(req);
	CHECK(et_analyze_fd_v1(req, fd, &result) == ET_CANCELLED && !result.data && !result.size);
	et_request_release_v1(req);
	CHECK(et_request_create_v1(ctx, json, &req) == ET_OK);
	et_ctx_release_v1(ctx);
	CHECK(lseek(fd, 5, SEEK_SET) == 5);
	CHECK(et_analyze_fd_v1(req, fd, &result) == ET_OK && result.size > 2);
	CHECK(lseek(fd, 0, SEEK_CUR) == 5);
	CHECK(fwrite(result.data, 1, result.size, stdout) == result.size);
	et_buffer_free_v1(&result);
	et_buffer_free_v1(&result);
	CHECK(!result.data && result.size == 0);
	CHECK(et_analyze_fd_v1(req, fd, &result) == ET_INVALID);
	et_request_release_v1(req);
	cfg.struct_size = sizeof(cfg);
	cfg.max_result_bytes = 1;
	CHECK(et_ctx_create_v1(&cfg, &ctx) == ET_OK);
	CHECK(et_request_create_v1(ctx, json, &req) == ET_OK);
	CHECK(et_analyze_fd_v1(req, fd, &result) == ET_LIMIT && !result.data);
	et_request_release_v1(req);
	et_ctx_release_v1(ctx);
	return close(fd) != 0;
}
