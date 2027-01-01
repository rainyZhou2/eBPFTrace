// SPDX-License-Identifier: Apache-2.0
#include "queue_pair.h"

#include <arpa/inet.h>
#include <algorithm>
#include <array>
#include <cerrno>
#include <cstring>
#include <format>
#include <string_view>
#if __has_include(<rdma/rdma_cma.h>)
#include <rdma/rdma_cma.h>
#include <unistd.h>
#endif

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
           etrace_transport_fact& out, const etrace_qp::Visible* consumption = nullptr) {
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
	if (consumption && consumption->generation) {
		auto local = state.receiver.resource(consumption->generation);
		local["generation"] = std::to_string(consumption->generation);
		event["resources"].push_back(std::move(local));
	}
	if (consumption && consumption->tag.epoch) {
		const auto& tag = consumption->tag;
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

namespace {
#if __has_include(<rdma/rdma_cma.h>)
bool single_erdma_port(ibv_context* context) {
	// Some eRDMA providers leave IBV_QP_PORT unset. Only a single active port on the
	// exact CM device can resolve that omission. Never override a reported port.
	if (!context || !context->device)
		return false;
	const auto& name = context->device->name;
	const auto size = strnlen(name, sizeof(name));
	std::string_view device(name, size);
	if (size == sizeof(name) || !device.starts_with("erdma_") || size <= 6 ||
	    device.find_first_not_of("0123456789", 6) != std::string_view::npos)
		return false;
	std::array<char, 256> path{};
	auto end = std::format_to_n(path.begin(), path.size() - 1, "/sys/class/infiniband/{}/device/driver", device);
	if (end.size >= static_cast<ptrdiff_t>(path.size()))
		return false;
	std::array<char, 512> target{};
	const auto length = readlink(path.data(), target.data(), target.size());
	if (length <= 0 || static_cast<size_t>(length) >= target.size() ||
	    !std::string_view(target.data(), length).ends_with("/erdma"))
		return false;
	ibv_device_attr physical{};
	ibv_port_attr port{};
	return !ibv_query_device(context, &physical) && physical.phys_port_cnt == 1 &&
	       !ibv_query_port(context, 1, &port) && port.state == IBV_PORT_ACTIVE &&
	       port.link_layer == IBV_LINK_LAYER_ETHERNET;
}
#endif

int connect_tracker(etrace_qp* state, const etrace_endpoint* peer, uint64_t epoch, int exclusive_cqs,
                    const rdma_cm_id* cm) {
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
	if (attr.qp_state != IBV_QPS_RTS || attr.dest_qp_num != peer->qp)
		return ENOTCONN;
#if __has_include(<rdma/rdma_cma.h>)
	if (cm && (cm->qp != state->qp || cm->verbs != qp.context || cm->port_num != state->local.port ||
	           cm->ps != RDMA_PS_TCP))
		return ENOTCONN;
	if (attr.port_num != state->local.port &&
	    (attr.port_num || !cm || cm->port_num != 1 || !single_erdma_port(qp.context)))
		return ENOTCONN;
#else
	if (cm)
		return ENOTSUP;
	if (attr.port_num != state->local.port)
		return ENOTCONN;
#endif
	state->peer = *peer;
	state->epoch = epoch;
	return 0;
}
}  // namespace

extern "C" int etrace_qp_connect(etrace_qp* state, const etrace_endpoint* peer, uint64_t epoch, int exclusive_cqs) {
	return connect_tracker(state, peer, epoch, exclusive_cqs, nullptr);
}

extern "C" int etrace_qp_connect_cm(etrace_qp* state, const rdma_cm_id* id, const etrace_endpoint* peer, uint64_t epoch,
                                    int exclusive_cqs) {
	if (!id)
		return EINVAL;
	try {
		return connect_tracker(state, peer, epoch, exclusive_cqs, id);
	} catch (...) {
		return EIO;
	}
}

extern "C" int etrace_post_segment(etrace_qp* state, ibv_send_wr* wr, ibv_send_wr** bad, const etrace_segment* segment,
                                   etrace_post_receipt* receipt, etrace_transport_fact* post) {
	return etrace_post_segments(state, wr, bad, 1, segment, receipt, post);
}

extern "C" int etrace_post_segments(etrace_qp* state, ibv_send_wr* wr, ibv_send_wr** bad, size_t count,
                                    const etrace_segment* segments, etrace_post_receipt* receipts,
                                    etrace_transport_fact* posts) {
	constexpr size_t limit = 256;
	if (count <= limit) {
		if (receipts)
			std::fill_n(receipts, count, etrace_post_receipt{});
		if (posts)
			std::fill_n(posts, count, etrace_transport_fact{});
	}
	if (!state || !wr || !bad)
		return EINVAL;
	auto unobserved = [&] {
		auto rc = etrace_post_send(state, wr, bad);
		state->lost();
		return rc;
	};
	if (!state->epoch || !segments || !receipts || !posts || !count || count > limit)
		return unobserved();

	std::array<ibv_send_wr*, limit> entries;
	auto* cursor = wr;
	for (size_t i = 0; i < count; ++i) {
		if (!cursor)
			return unobserved();
		entries[i] = cursor;
		cursor = cursor->next;
	}
	if (cursor)
		return unobserved();
	const auto when = unix_ns();
	ibv_send_wr* failed = nullptr;
	const auto rc = ibv_post_send(state->qp, wr, &failed);
	if (rc) {
		*bad = failed;
		auto stop = std::find(entries.begin(), entries.begin() + count, failed);
		if (stop == entries.begin() + count) {
			state->lost();
			return rc;
		}
		count = stop - entries.begin();
	}
	// A duplicate in the accepted prefix would make even the first matching receipt ambiguous.
	std::array<uint64_t, limit> ids;
	for (size_t i = 0; i < count; ++i)
		ids[i] = entries[i]->wr_id;
	std::sort(ids.begin(), ids.begin() + count);
	const bool unique = std::adjacent_find(ids.begin(), ids.begin() + count) == ids.begin() + count;
	for (size_t i = 0; i < count; ++i) {
		try {
			auto& request = *entries[i];
			etrace_post_receipt record{};
			if (!(request.send_flags & IBV_SEND_SIGNALED) ||
			    !state->tracker.post(request.wr_id, when, &record.wr_generation) || !unique ||
			    !(record.required_proof = required_proof(request, segments[i]))) {
				state->lost();
				continue;
			}
			std::memcpy(record.source, state->local.instance, sizeof(record.source));
			std::memcpy(record.destination, state->peer.instance, sizeof(record.destination));
			record.segment = segments[i];
			record.connection_epoch = state->epoch;
			record.wr_id = request.wr_id;
			if (state->sent.size() >= etrace_qp::capacity ||
			    encode(*state, record, Stage::post, 0, when, posts[i])) {
				state->lost();
				continue;
			}
			record.sequence = posts[i].sequence;
			const auto expected = request.opcode == IBV_WR_SEND        ? IBV_WC_SEND
			                      : request.opcode == IBV_WR_RDMA_READ ? IBV_WC_RDMA_READ
			                                                           : IBV_WC_RDMA_WRITE;
			etrace_qp::Sent sent{record.wr_generation, expected, {}};
			if (etrace_encode_receipt(&record, &sent.wire) ||
			    !state->sent.emplace(record.wr_id, sent).second) {
				posts[i] = {};
				state->lost();
				continue;
			}
			receipts[i] = record;
		} catch (...) {
			posts[i] = {};
			state->lost();
		}
	}
	return rc;
}

extern "C" int etrace_send_resume(etrace_qp* state, const etrace_post_receipt* receipt) {
	if (!state || !receipt || !state->epoch || receipt->connection_epoch != state->epoch ||
	    !token(receipt->source) || std::strcmp(receipt->source, state->local.instance))
		return EINVAL;
	auto pending = state->completed_sends.find(receipt->wr_generation);
	if (pending == state->completed_sends.end())
		return ENOENT;
	etrace_wire_receipt wire{};
	if (etrace_encode_receipt(receipt, &wire) || std::memcmp(&pending->second, &wire, sizeof(wire)))
		return EINVAL;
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
		                     &position->second))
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

namespace {
constexpr uint8_t wire_version = 1;
static_assert(sizeof(etrace_wire_receipt) == 2 + 32 * 2 + 65 + 3 * 4 + 4 * 8);

bool valid_receipt(const etrace_post_receipt& r) {
	return token(r.source) && std::strlen(r.source) == 32 && token(r.destination) &&
	       std::strlen(r.destination) == 32 && token(r.segment.transfer_id) && r.segment.bytes &&
	       r.connection_epoch && r.sequence && r.wr_generation && r.required_proof >= ETRACE_RECV_CQE &&
	       r.required_proof <= ETRACE_READ_OBSERVED;
}

struct Dispatch {
	std::array<const etrace_receive_frame*, 256> frames;
	size_t count;
	etrace_consume_receive consume;
	void* context;
};

int decode_frame(void* context, const ibv_wc* wc, etrace_segment* expected, etrace_post_receipt* receipt) {
	const auto& state = *static_cast<Dispatch*>(context);
	auto end = state.frames.begin() + state.count;
	auto it = std::lower_bound(state.frames.begin(), end, wc->wr_id,
	                           [](auto* frame, uint64_t id) { return frame->receive_wr_id < id; });
	if (it == end || (*it)->receive_wr_id != wc->wr_id)
		return ENOENT;
	if (it + 1 != end && (*(it + 1))->receive_wr_id == wc->wr_id)
		return EEXIST;
	const auto* frame = *it;
	auto data = frame->receipt.bytes;
	if (*data++ != wire_version)
		return EPROTO;
	receipt->required_proof = *data++;
	std::memcpy(receipt->source, data, 32);
	std::memcpy(receipt->destination, data + 32, 32);
	std::memcpy(receipt->segment.transfer_id, data + 64, 65);
	data += 129;
	auto read = [&data](auto& value) {
		for (size_t i = 0; i < sizeof(value); ++i)
			value = (value << 8) | *data++;
	};
	read(receipt->segment.channel);
	read(receipt->segment.segment);
	read(receipt->segment.bytes);
	read(receipt->connection_epoch);
	read(receipt->sequence);
	read(receipt->wr_id);
	read(receipt->wr_generation);
	etrace_wire_receipt canonical{};
	if (etrace_encode_receipt(receipt, &canonical) ||
	    std::memcmp(frame->receipt.bytes, canonical.bytes, sizeof(canonical.bytes)))
		return EPROTO;
	*expected = frame->expected;
	return 0;
}
}  // namespace

extern "C" int etrace_encode_receipt(const etrace_post_receipt* receipt, etrace_wire_receipt* wire) {
	if (!wire)
		return EINVAL;
	*wire = {};
	if (!receipt || !valid_receipt(*receipt))
		return EINVAL;
	auto data = wire->bytes;
	*data++ = wire_version;
	*data++ = static_cast<uint8_t>(receipt->required_proof);
	std::memcpy(data, receipt->source, 32);
	std::memcpy(data + 32, receipt->destination, 32);
	std::memcpy(data + 64, receipt->segment.transfer_id, std::strlen(receipt->segment.transfer_id));
	data += 129;
	auto write = [&data](auto value) {
		for (size_t i = sizeof(value); i; --i)
			*data++ = static_cast<uint8_t>(value >> ((i - 1) * 8));
	};
	write(receipt->segment.channel);
	write(receipt->segment.segment);
	write(receipt->segment.bytes);
	write(receipt->connection_epoch);
	write(receipt->sequence);
	write(receipt->wr_id);
	write(receipt->wr_generation);
	return 0;
}

extern "C" int etrace_dispatch_frames(etrace_qp* state, int count, ibv_wc* completions, etrace_receive_result* results,
                                      const etrace_receive_frame* frames, size_t frame_count,
                                      etrace_consume_receive consume, void* context) {
	if (!consume)
		return -EINVAL;
	Dispatch dispatch{{}, 0, consume, context};
	if (frames && frame_count <= dispatch.frames.size()) {
		dispatch.count = frame_count;
		for (size_t i = 0; i < frame_count; ++i)
			dispatch.frames[i] = frames + i;
		std::sort(dispatch.frames.begin(), dispatch.frames.begin() + frame_count,
		          [](auto* a, auto* b) { return a->receive_wr_id < b->receive_wr_id; });
	}
	auto apply = +[](void* opaque, const ibv_wc* wc) {
		auto& d = *static_cast<Dispatch*>(opaque);
		return d.consume(d.context, wc);
	};
	return etrace_dispatch_recv(state, count, completions, results, decode_frame, apply, &dispatch);
}
