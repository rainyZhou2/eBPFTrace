#include "etrace_verbs.h"
#include <cstring>
#include <memory>
#include "queue_pair.h"

using namespace etrace::sdk;
etrace_qp::etrace_qp(ibv_qp* q, uint8_t port, uint64_t lifetime)
    : qp(q),
      tracker(out, q->context->device->name, port, q->qp_num, lifetime),
      receiver(out, q->context->device->name, port, q->qp_num, lifetime, true) {
	if (out.host().size() < sizeof(local.host))
		std::memcpy(local.host, out.host().data(), out.host().size());
	if (out.instance().size() < sizeof(local.instance))
		std::memcpy(local.instance, out.instance().data(), out.instance().size());
	local.lifetime = lifetime;
	local.port = port;
	local.qp = q->qp_num;
}
extern "C" etrace_qp* etrace_qp_open(ibv_qp* qp, uint8_t port, uint64_t lifetime) {
	if (!qp || !qp->send_cq || !qp->context || !qp->context->device)
		return nullptr;
	try {
		return std::make_unique<etrace_qp>(qp, port, lifetime).release();
	} catch (...) {
		return nullptr;
	}
}
extern "C" void etrace_qp_close(etrace_qp* state) {
	std::unique_ptr<etrace_qp> owner(state);
}
extern "C" int etrace_post_send(etrace_qp* state, ibv_send_wr* wr, ibv_send_wr** bad) {
	if (!state || !wr || !bad)
		return EINVAL;
	const auto when = unix_ns();
	ibv_send_wr* failed = nullptr;
	int rc = ibv_post_send(state->qp, wr, &failed);
	constexpr size_t max_chain = 16384;
	if (rc) {
		*bad = failed;
		auto* cursor = wr;
		for (size_t i = 0; cursor && cursor != failed && i < max_chain; ++i)
			cursor = cursor->next;
		if (!failed || failed != cursor) {
			state->lost();
			return rc;
		}
	}
	try {
		for (size_t i = 0; wr && (!rc || wr != failed); wr = wr->next, ++i) {
			if (i >= max_chain) {
				state->lost();
				break;
			}
			if (!(wr->send_flags & IBV_SEND_SIGNALED) || !state->tracker.post(wr->wr_id, when))
				state->lost();
		}
	} catch (...) {
		state->lost();
	}
	return rc;
}
extern "C" int etrace_poll_send(etrace_qp* state, int count, ibv_wc* wc) {
	if (!state || !wc || count < 1)
		return -EINVAL;
	int n = ibv_poll_cq(state->qp->send_cq, count, wc);
	const auto when = unix_ns();
	if (n < 0)
		state->lost();
	for (int i = 0; i < n; ++i) {
		try {
			uint64_t generation = 0;
			auto sent = state->sent.extract(wc[i].wr_id);
			if (!state->tracker.complete(wc[i].qp_num, wc[i].wr_id, wc[i].status == IBV_WC_SUCCESS, when,
			                             &generation)) {
				state->lost();
			} else if (generation && !sent.empty()) {
				if (generation != sent.mapped().generation || wc[i].opcode != sent.mapped().expected) {
					state->lost();
					continue;
				}
				auto& completed = state->completed_sends;
				completed.emplace(generation, sent.mapped().wire);
				if (completed.size() > etrace_qp::capacity)
					completed.erase(completed.begin());
			}
		} catch (...) {
			state->lost();
		}
	}
	return n;
}
extern "C" uint64_t etrace_qp_dropped(const etrace_qp* state) {
	return state ? state->unknown + state->out.dropped() : 0;
}

extern "C" int etrace_qp_profile_device(etrace_qp* state, int device, etrace_receive_probe probe) {
	if (!state || !state->epoch || device < 0 || !probe || state->probe)
		return EINVAL;
	state->profile_device = device;
	state->probe = probe;
	return 0;
}

extern "C" int etrace_post_recv(etrace_qp* state, ibv_recv_wr* wr, ibv_recv_wr** bad) {
	if (!state || !wr || !bad || !state->qp->recv_cq)
		return EINVAL;
	auto when = unix_ns();
	ibv_recv_wr* failed = nullptr;
	int rc = ibv_post_recv(state->qp, wr, &failed);
	bool rejected = !state->epoch;
	if (rc) {
		*bad = failed;
		auto* cursor = wr;
		for (size_t i = 0; cursor && cursor != failed && i < etrace_qp::capacity; ++i)
			cursor = cursor->next;
		rejected = rejected || !failed || failed != cursor;
	}
	if (rejected)
		state->lost();
	try {
		size_t count = 0;
		for (; wr && count++ < etrace_qp::capacity; wr = wr->next) {
			if (rc && wr == failed)
				rejected = true;
			// Consume rejected tickets as well so a later retry cannot inherit a stale WR identity.
			etrace_receive_tag tag{};
			if (state->probe && (state->probe(state->profile_device, state->local.qp, wr->wr_id, &tag) ||
			                     !tag.value[0] || tag.value[sizeof(tag.value) - 1]))
				tag = {};
			if (rejected)
				continue;
			uint64_t accepted = 0;
			state->tags.erase(wr->wr_id);
			if (!state->receiver.post(wr->wr_id, when, &accepted)) {
				state->lost();
			} else if (tag.epoch) {
				if (state->tags.size() >= etrace_qp::capacity)
					state->lost();
				else
					state->tags.emplace(wr->wr_id, etrace_qp::TaggedPost{accepted, tag});
			}
		}
		if (wr)
			state->lost();
	} catch (...) {
		state->lost();
	}
	return rc;
}

extern "C" int etrace_poll_recv(etrace_qp* state, int count, ibv_wc* wc, uint64_t* generations) {
	if (!state || !wc || !generations || count < 1 || !state->qp->recv_cq)
		return -EINVAL;
	int n = ibv_poll_cq(state->qp->recv_cq, count, wc);
	const auto when = unix_ns();
	if (n < 0)
		state->lost();
	for (int i = 0; i < n; ++i) {
		generations[i] = 0;
		try {
			auto& c = wc[i];
			auto marker = state->tags.extract(c.wr_id);
			uint64_t generation = 0;
			if (!state->receiver.complete(c.qp_num, c.wr_id, c.status == IBV_WC_SUCCESS, when,
			                              &generation)) {
				state->lost();
				continue;
			}
			// Error CQEs only guarantee status, QP number, WR ID and vendor error.
			if (!generation)
				continue;
			bool immediate = c.opcode == IBV_WC_RECV_RDMA_WITH_IMM && (c.wc_flags & IBV_WC_WITH_IMM);
			if ((!immediate && (c.opcode != IBV_WC_RECV || (c.wc_flags & IBV_WC_WITH_IMM))) ||
			    state->received.size() >= etrace_qp::capacity) {
				state->lost();
				continue;
			}
			const auto tag = !marker.empty() && marker.mapped().generation == generation
			                         ? marker.mapped().tag
			                         : etrace_receive_tag{};
			state->received.emplace(
			        generation, etrace_qp::Received{tag, c.byte_len, immediate ? c.imm_data : 0, when,
			                                        immediate ? ETRACE_IMMEDIATE_CQE : ETRACE_RECV_CQE});
			generations[i] = generation;
		} catch (...) {
			state->lost();
		}
	}
	return n;
}
