#ifndef ETRACE_ANALYZE_H
#define ETRACE_ANALYZE_H
#include <stddef.h>
#include <stdint.h>
#ifdef __cplusplus
extern "C" {
#endif

#define ET_ANALYZE_ABI_V1 1u
typedef struct et_ctx et_ctx;
typedef struct et_request et_request;
typedef struct {
	uint32_t struct_size;
	uint32_t abi_version;
	uint64_t max_input_bytes;
	uint64_t max_result_bytes;
	uint32_t max_inflight;
	uint32_t reserved;
} et_config_v1;

typedef struct {
	const uint8_t* data;
	size_t size;
} et_view;
typedef struct {
	uint8_t* data;
	size_t size;
} et_buffer;

enum et_code {
	ET_OK = 0,
	ET_INVALID = 1,
	ET_UNSUPPORTED = 2,
	ET_LIMIT = 3,
	ET_CANCELLED = 4,
	ET_DEADLINE = 5,
	ET_IO = 6,
	ET_INTERNAL = 7,
	ET_BUSY = 8,
	ET_DENIED = 9
};

uint32_t et_abi_version(void);
int32_t et_ctx_create_v1(const et_config_v1* cfg, et_ctx** out);
int32_t et_request_create_v1(et_ctx* ctx, et_view options_json, et_request** out);
int32_t et_analyze_fd_v1(et_request* req, int fd, et_buffer* result);
int32_t et_analyze_bytes_v1(et_request* req, et_view input, et_buffer* result);
void et_request_cancel_v1(et_request* req);
void et_request_release_v1(et_request* req);
void et_buffer_free_v1(et_buffer* buf);
void et_ctx_release_v1(et_ctx* ctx);

#ifdef __cplusplus
}
#endif
#endif
