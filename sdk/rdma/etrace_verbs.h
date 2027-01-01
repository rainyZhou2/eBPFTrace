#pragma once
#include <infiniband/verbs.h>
#include "receive_probe.h"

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

// Exchange fields over the authenticated control plane, never the native struct representation.
struct etrace_endpoint {
	char host[65];
	char instance[33];
	uint64_t lifetime;
	uint32_t qp;
	uint8_t port;
};
struct etrace_segment {
	char transfer_id[65];
	uint32_t channel, segment, bytes;
};
enum etrace_visibility { ETRACE_RECV_CQE = 1, ETRACE_IMMEDIATE_CQE, ETRACE_WRITE_ACK, ETRACE_READ_OBSERVED };
struct etrace_post_receipt {
	char source[33], destination[33];
	struct etrace_segment segment;
	uint64_t connection_epoch, sequence, wr_id, wr_generation;
	uint32_t required_proof;
};
// One local FactBatch for a separately authorized uploader. Zero sequence means no exportable fact.
struct etrace_transport_fact {
	uint64_t sequence;
	char json[4096];
};
int etrace_qp_endpoint(const struct etrace_qp* tracker, struct etrace_endpoint* local);
int etrace_qp_connect(struct etrace_qp* tracker, const struct etrace_endpoint* peer, uint64_t epoch, int exclusive_cqs);
struct rdma_cm_id;
// Optional established CM binding. The caller owns the CM ID and its QP throughout this call.
int etrace_qp_connect_cm(struct etrace_qp* tracker, const struct rdma_cm_id* id, const struct etrace_endpoint* peer,
                         uint64_t epoch, int exclusive_cqs);
// Register once after connect. The profiler must outlive this tracker.
int etrace_qp_profile_device(struct etrace_qp* tracker, int device, etrace_receive_probe probe);
// Verbs wrappers return the original provider status. Only single, signaled requests produce a receipt.
int etrace_post_segment(struct etrace_qp* tracker, struct ibv_send_wr* wr, struct ibv_send_wr** bad,
                        const struct etrace_segment* segment, struct etrace_post_receipt* receipt,
                        struct etrace_transport_fact* post);
// One provider call. Arrays have count elements (1..256), in WR order. Zero sequences are not exportable.
int etrace_post_segments(struct etrace_qp* tracker, struct ibv_send_wr* wr, struct ibv_send_wr** bad, size_t count,
                         const struct etrace_segment* segments, struct etrace_post_receipt* receipts,
                         struct etrace_transport_fact* posts);
// Call only when the waiting application has observed successful local completion.
int etrace_send_resume(struct etrace_qp* tracker, const struct etrace_post_receipt* receipt);
int etrace_post_recv(struct etrace_qp* tracker, struct ibv_recv_wr* wr, struct ibv_recv_wr** bad);
// generations has count elements. A zero entry means this CQE cannot establish visibility.
int etrace_poll_recv(struct etrace_qp* tracker, int count, struct ibv_wc* completions, uint64_t* generations);
// expected is independently decoded from the receiving protocol, generation is zero for one-sided ACKs.
int etrace_remote_visible(struct etrace_qp* tracker, const struct etrace_segment* expected,
                          const struct etrace_post_receipt* receipt, enum etrace_visibility proof, uint64_t generation,
                          struct etrace_transport_fact* visible);
int etrace_remote_consume(struct etrace_qp* tracker, uint64_t visible_sequence, struct etrace_transport_fact* consumed);
// The decoder authenticates the receipt and independently reads the message identity from the protocol.
// The consumer returns zero only after actually consuming the message. Callbacks borrow their arguments.
typedef int (*etrace_decode_receive)(void* context, const struct ibv_wc* completion, struct etrace_segment* expected,
                                     struct etrace_post_receipt* receipt);
typedef int (*etrace_consume_receive)(void* context, const struct ibv_wc* completion);
struct etrace_receive_result {
	int evidence_status;
	int consumer_status;
	struct etrace_transport_fact visible, consumed;
};
// Poll and dispatch successful CQEs. Arrays have count elements. Returns the provider poll result.
int etrace_dispatch_recv(struct etrace_qp* tracker, int count, struct ibv_wc* completions,
                         struct etrace_receive_result* results, etrace_decode_receive decode,
                         etrace_consume_receive consume, void* context);
// Fixed v1 sideband framing requires an authenticated channel. Only the receipt bytes are transmitted.
struct etrace_wire_receipt {
	uint8_t bytes[175];
};
struct etrace_receive_frame {
	uint64_t receive_wr_id;
	struct etrace_segment expected;
	struct etrace_wire_receipt receipt;
};
int etrace_encode_receipt(const struct etrace_post_receipt* receipt, struct etrace_wire_receipt* wire);
int etrace_dispatch_frames(struct etrace_qp* tracker, int count, struct ibv_wc* completions,
                           struct etrace_receive_result* results, const struct etrace_receive_frame* frames,
                           size_t frame_count, etrace_consume_receive consume, void* context);
#ifdef __cplusplus
}
#endif
