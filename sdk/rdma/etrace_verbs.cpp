#include "etrace_verbs.h"
#include <memory>
#include "verbs_tracker.h"

using namespace etrace::sdk;
struct etrace_qp {
	ibv_qp* qp;
	Publisher out{"etrace-rdma"};
	VerbsTracker tracker;
	etrace_qp(ibv_qp* q, uint8_t port, uint64_t lifetime)
	    : qp(q), tracker(out, q->context->device->name, port, q->qp_num, lifetime) {}
	uint64_t unknown = 0;
	void lost() noexcept {
		++unknown;
		out.gap(1, "rdma_unmatched_or_unsupported");
	}
};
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
			if (!state->tracker.complete(wc[i].qp_num, wc[i].wr_id, wc[i].status == IBV_WC_SUCCESS, when))
				state->lost();
		} catch (...) {
			state->lost();
		}
	}
	return n;
}
extern "C" uint64_t etrace_qp_dropped(const etrace_qp* state) {
	return state ? state->unknown + state->out.dropped() : 0;
}
