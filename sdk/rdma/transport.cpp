// SPDX-License-Identifier: Apache-2.0
#include "queue_pair.h"

#include <arpa/inet.h>
#include <algorithm>
#include <array>
#include <cerrno>
#include <cstring>
#include <format>

namespace {
using etrace::sdk::identity;
using etrace::sdk::Json;
using etrace::sdk::unix_ns;

template <size_t N>
bool token(const char (&value)[N]) {
	const size_t n = strnlen(value, N);
	return n && n < N &&
	       std::all_of(
	               value, value + n,
	               [](unsigned char c) {
		               return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
		                      c == '-' || c == '_' || c == '.';
	               });
}

bool valid(const etrace_endpoint& endpoint) {
	return token(endpoint.host) && token(endpoint.instance) && std::strlen(endpoint.instance) == 32 &&
	       endpoint.port && endpoint.qp && endpoint.lifetime;
}

Json endpoint_key(const etrace_endpoint& ep) {
	auto key = Json::array({ep.instance, ep.port, ep.qp}).dump();
	auto result = identity("rdma_qp", key, ep.lifetime, ep.host);
	result["generation"] = std::to_string(ep.lifetime);
	return result;
}

Json event_id(const etrace_endpoint& ep, uint64_t sequence) {
	return {{"source_instance", std::format("transport-{}", ep.instance)}, {"sequence", std::to_string(sequence)}};
}

uint32_t required_proof(const ibv_send_wr& wr, const etrace_segment& s) {
	if (!s.bytes || !token(s.transfer_id) || !wr.sg_list || wr.num_sge < 1 || wr.num_sge > 1024)
		return 0;
	uint64_t bytes = 0;
	for (int i = 0; i < wr.num_sge; ++i)
		bytes += wr.sg_list[i].length;
	if (bytes != s.bytes)
		return 0;
	switch (wr.opcode) {
		case IBV_WR_SEND:
			return ETRACE_RECV_CQE;
		case IBV_WR_RDMA_WRITE_WITH_IMM:
			if (wr.imm_data == htonl(s.segment))
				return ETRACE_IMMEDIATE_CQE;
			return 0;
		case IBV_WR_RDMA_READ:
			return ETRACE_READ_OBSERVED;
		case IBV_WR_RDMA_WRITE:
			return ETRACE_WRITE_ACK;
		default:
			return 0;
	}
}

bool matches(const etrace_qp& state, const etrace_segment& expected, const etrace_post_receipt& receipt) {
	const auto& observed = receipt.segment;
	return state.epoch && state.epoch == receipt.connection_epoch && receipt.sequence && receipt.wr_generation &&
	       token(receipt.source) && token(receipt.destination) &&
	       !std::strcmp(receipt.source, state.peer.instance) &&
	       !std::strcmp(receipt.destination, state.local.instance) && token(expected.transfer_id) &&
	       token(observed.transfer_id) && !std::strcmp(expected.transfer_id, observed.transfer_id) &&
	       expected.channel == observed.channel && expected.segment == observed.segment && expected.bytes &&
	       expected.bytes == observed.bytes;
}

enum class Stage { post, visible, consumed };

int encode(etrace_qp& state, const etrace_post_receipt& receipt, Stage stage, uint64_t previous, uint64_t when,
           etrace_transport_fact& out, const etrace_receive_tag& tag = {}) {
	if (state.sequence == UINT64_MAX)
		return EOVERFLOW;
	const auto& src = stage == Stage::post ? state.local : state.peer;
	const auto& dst = stage == Stage::post ? state.peer : state.local;
	const auto& seg = receipt.segment;
	const auto seq = state.sequence + 1;
	constexpr const char* operations[] = {"", "SEND", "WRITE_IMM", "WRITE", "READ"};
	constexpr const char* proofs[] = {"", "recv_cqe", "immediate_cqe", "remote_protocol_ack",
	                                  "read_result_observed"};
	if (!receipt.required_proof || receipt.required_proof >= std::size(proofs))
		return EINVAL;
	Json payload = {{"transfer_id", seg.transfer_id},
	                {"connection_epoch", std::to_string(state.epoch)},
	                {"src", endpoint_key(src)},
	                {"dst", endpoint_key(dst)},
	                {"direction", "initiator_to_peer"},
	                {"bytes", std::to_string(seg.bytes)},
	                {"channel", seg.channel},
	                {"segment", seg.segment},
	                {"transport", "RDMA"},
	                {"operation", operations[receipt.required_proof]},
	                {"outcome", "SATISFIED"},
	                {"exclusive_cq", true},
	                {"signaled", true},
	                {"wr_id", std::to_string(receipt.wr_id)},
	                {"wr_generation", std::to_string(receipt.wr_generation)}};
	if (stage == Stage::post) {
		payload["stage"] = "LOCAL_POST";
		payload["proof"] = "posted";
	} else {
		bool visible = stage == Stage::visible;
		payload["stage"] = visible ? "REMOTE_VISIBLE" : "REMOTE_CONSUME";
		payload["proof"] = visible ? proofs[receipt.required_proof] : "consumed";
		payload["previous"] = event_id(visible ? src : dst, previous);
	}
	auto key = identity("rdma_transfer", seg.transfer_id, state.epoch, state.out.job());
	key["generation"] = std::to_string(state.epoch);
	auto stamp = state.out.stamp(when);
	for (auto field : {"raw_ns", "normalized_ns", "uncertainty_ns", "calibration_epoch"})
		stamp[field] = std::to_string(stamp.at(field).get<uint64_t>());
	Json event = {{"id", event_id(state.local, seq)},
	              {"stamp", std::move(stamp)},
	              {"provider", "etrace-transport"},
	              {"job_id", state.out.job()},
	              {"host_id", state.out.host()},
	              {"schema_version", 1},
	              {"contract_revision", 1},
	              {"resources", Json::array({key})},
	              {"transfer_segment", std::move(payload)}};
	if (stage == Stage::consumed && tag.epoch) {
		auto marker = identity("rdma_receive", tag.value, tag.epoch, state.out.job());
		marker["generation"] = std::to_string(tag.epoch);
		event["resources"].push_back(std::move(marker));
	}
	Json batch = {{"batch_id", std::format("transport-{}-{}", state.local.instance, seq)},
	              {"events", Json::array({event})}};
	auto bytes = batch.dump();
	if (bytes.size() >= sizeof(out.json))
		return EMSGSIZE;
	std::memcpy(out.json, bytes.c_str(), bytes.size() + 1);
	out.sequence = seq;
	state.sequence = seq;
	return 0;
}
}  // namespace

extern "C" int etrace_qp_endpoint(const etrace_qp* state, etrace_endpoint* local) {
	if (!state || !local || !valid(state->local))
		return EINVAL;
	*local = state->local;
	return 0;
}

extern "C" int etrace_qp_connect(etrace_qp* state, const etrace_endpoint* peer, uint64_t epoch, int exclusive_cqs) {
	if (!state || !peer || !epoch || !valid(*peer) || !valid(state->local) || state->epoch ||
	    !std::strcmp(peer->instance, state->local.instance))
		return EINVAL;
	const auto& qp = *state->qp;
	if (exclusive_cqs != 1 || qp.qp_type != IBV_QPT_RC || qp.srq || !qp.recv_cq || qp.recv_cq == qp.send_cq)
		return ENOTSUP;
	ibv_qp_attr attr{};
	ibv_qp_init_attr init{};
	int rc = ibv_query_qp(state->qp, &attr, IBV_QP_STATE | IBV_QP_DEST_QPN | IBV_QP_PORT, &init);
	if (rc)
		return rc;
	if (attr.qp_state != IBV_QPS_RTS || attr.dest_qp_num != peer->qp || attr.port_num != state->local.port)
		return ENOTCONN;
	state->peer = *peer;
	state->epoch = epoch;
	return 0;
}

extern "C" int etrace_post_segment(etrace_qp* state, ibv_send_wr* wr, ibv_send_wr** bad, const etrace_segment* segment,
                                   etrace_post_receipt* receipt, etrace_transport_fact* post) {
	if (post)
		*post = {};
	if (receipt)
		*receipt = {};
	if (!state || !wr || !bad)
		return EINVAL;
	if (!state->epoch || !segment || !receipt || !post || wr->next || !(wr->send_flags & IBV_SEND_SIGNALED))
		return etrace_post_send(state, wr, bad);
	auto proof = required_proof(*wr, *segment);
	const auto when = unix_ns();
	auto rc = ibv_post_send(state->qp, wr, bad);
	if (rc)
		return rc;
	try {
		etrace_post_receipt record{};
		if (!state->tracker.post(wr->wr_id, when, &record.wr_generation) || !proof) {
			state->lost();
			return rc;
		}
		std::memcpy(record.source, state->local.instance, sizeof(record.source));
		std::memcpy(record.destination, state->peer.instance, sizeof(record.destination));
		record.segment = *segment;
		record.connection_epoch = state->epoch;
		record.wr_id = wr->wr_id;
		record.required_proof = proof;
		if (encode(*state, record, Stage::post, 0, when, *post)) {
			state->lost();
			return rc;
		}
		record.sequence = post->sequence;
		*receipt = record;
	} catch (...) {
		state->lost();
	}
	return rc;
}

extern "C" int etrace_send_resume(etrace_qp* state, const etrace_post_receipt* receipt) {
	if (!state || !receipt || !state->epoch || receipt->connection_epoch != state->epoch ||
	    !token(receipt->source) || std::strcmp(receipt->source, state->local.instance))
		return EINVAL;
	auto pending = state->completed_sends.find(receipt->wr_generation);
	if (pending == state->completed_sends.end() || pending->second != receipt->wr_id)
		return ENOENT;
	state->completed_sends.erase(pending);
	try {
		if (state->tracker.resume(receipt->wr_generation, unix_ns()))
			return 0;
	} catch (...) {
		state->lost();
	}
	return EIO;
}

extern "C" int etrace_remote_visible(etrace_qp* state, const etrace_segment* expected,
                                     const etrace_post_receipt* receipt, etrace_visibility proof, uint64_t generation,
                                     etrace_transport_fact* visible) {
	if (visible)
		*visible = {};
	if (!state || !expected || !receipt || !visible || !matches(*state, *expected, *receipt) ||
	    receipt->required_proof != static_cast<uint32_t>(proof) || proof < ETRACE_RECV_CQE ||
	    proof > ETRACE_READ_OBSERVED)
		return EINVAL;
	if (state->peer_posts.contains(receipt->sequence) || receipt->sequence <= state->retired_through)
		return EALREADY;
	if (state->pending.size() >= etrace_qp::capacity)
		return ENOBUFS;
	uint64_t when = unix_ns();
	etrace_receive_tag tag{};
	if (proof == ETRACE_RECV_CQE || proof == ETRACE_IMMEDIATE_CQE) {
		auto position = state->received.find(generation);
		if (position == state->received.end())
			return ENOENT;
		auto& cqe = position->second;
		if (cqe.proof != proof || cqe.bytes != expected->bytes ||
		    (proof == ETRACE_IMMEDIATE_CQE && cqe.immediate != htonl(expected->segment)))
			return EINVAL;
		when = cqe.at;
		tag = cqe.tag;
	} else if (generation) {
		return EINVAL;
	}
	const auto seq = state->sequence + 1;
	try {
		state->pending.emplace(seq, etrace_qp::Visible{tag, *receipt, generation});
		state->peer_posts.emplace(receipt->sequence, seq);
		auto rc = encode(*state, *receipt, Stage::visible, receipt->sequence, when, *visible);
		if (rc) {
			state->pending.erase(seq);
			state->peer_posts.erase(receipt->sequence);
			return rc;
		}
		if (generation)
			state->received.erase(generation);
		if (state->peer_posts.size() > etrace_qp::capacity) {
			state->retired_through = state->peer_posts.begin()->first;
			state->peer_posts.erase(state->peer_posts.begin());
		}
		return 0;
	} catch (...) {
		state->pending.erase(seq);
		state->peer_posts.erase(receipt->sequence);
		state->lost();
		return EIO;
	}
}

extern "C" int etrace_remote_consume(etrace_qp* state, uint64_t sequence, etrace_transport_fact* consumed) {
	if (consumed)
		*consumed = {};
	if (!state || !sequence || !consumed)
		return EINVAL;
	auto position = state->pending.find(sequence);
	if (position == state->pending.end())
		return ENOENT;
	const auto when = unix_ns();
	const auto generation = position->second.generation;
	try {
		if (auto rc = encode(*state, position->second.post, Stage::consumed, sequence, when, *consumed,
		                     position->second.tag))
			return rc;
		state->pending.erase(position);
	} catch (...) {
		state->lost();
		return EIO;
	}
	try {
		if (generation && !state->receiver.resume(generation, when))
			state->lost();
	} catch (...) {
		state->lost();
	}
	return 0;
}

extern "C" int etrace_dispatch_recv(etrace_qp* state, int count, ibv_wc* completions, etrace_receive_result* results,
                                    etrace_decode_receive decode, etrace_consume_receive consume, void* context) {
	constexpr size_t max_poll = 256;
	if (!state || !state->epoch || !completions || !results || !decode || !consume || count < 1 ||
	    static_cast<size_t>(count) > max_poll)
		return -EINVAL;
	std::array<uint64_t, max_poll> generations{};
	const auto n = etrace_poll_recv(state, count, completions, generations.data());
	for (int i = 0; i < n; ++i) {
		auto& result = results[i];
		result = {};
		const auto& wc = completions[i];
		if (wc.status != IBV_WC_SUCCESS) {
			result.evidence_status = EIO;
			result.consumer_status = ECANCELED;
			continue;
		}
		const auto generation = generations[i];
		result.evidence_status = ENODATA;
		if (generation) {
			etrace_segment expected{};
			etrace_post_receipt receipt{};
			try {
				auto rc = decode(context, &wc, &expected, &receipt);
				auto proof = wc.opcode == IBV_WC_RECV ? ETRACE_RECV_CQE : ETRACE_IMMEDIATE_CQE;
				result.evidence_status = rc ? rc
				                            : etrace_remote_visible(state, &expected, &receipt, proof,
				                                                    generation, &result.visible);
			} catch (...) {
				result.evidence_status = EIO;
			}
			if (result.evidence_status) {
				state->received.erase(generation);
				state->lost();
			}
		}
		// Instrumentation failure must not prevent an application from processing its own completion.
		try {
			result.consumer_status = consume(context, &wc);
		} catch (...) {
			result.consumer_status = EIO;
		}
		if (result.visible.sequence) {
			result.evidence_status =
			        result.consumer_status
			                ? ECANCELED
			                : etrace_remote_consume(state, result.visible.sequence, &result.consumed);
			if (result.evidence_status) {
				state->pending.erase(result.visible.sequence);
				state->lost();
			}
		}
	}
	return n;
}
