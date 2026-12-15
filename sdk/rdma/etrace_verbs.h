#pragma once
#include <infiniband/verbs.h>

#ifdef __cplusplus
extern "C" {
#endif
struct etrace_qp;
// Single owner, one fresh QP and its dedicated send CQ. Destroy before releasing either.
struct etrace_qp* etrace_qp_open(struct ibv_qp* qp, uint8_t port, uint64_t lifetime);
void etrace_qp_close(struct etrace_qp* tracker);
int etrace_post_send(struct etrace_qp* tracker, struct ibv_send_wr* wr, struct ibv_send_wr** bad);
int etrace_poll_send(struct etrace_qp* tracker, int count, struct ibv_wc* completions);
uint64_t etrace_qp_dropped(const struct etrace_qp* tracker);
#ifdef __cplusplus
}
#endif
