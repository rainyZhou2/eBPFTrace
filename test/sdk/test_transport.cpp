// SPDX-License-Identifier: Apache-2.0
#include "etrace_verbs.h"

#include <arpa/inet.h>
#include <sys/un.h>
#include <unistd.h>
#include <cassert>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <memory>
#include <nlohmann/json.hpp>
#if __has_include(<rdma/rdma_cma.h>)
#include <rdma/rdma_cma.h>
#endif

using Json = nlohmann::json;

extern "C" int ibv_query_qp(ibv_qp* qp, ibv_qp_attr* attr, int, ibv_qp_init_attr*) {
	attr->qp_state = IBV_QPS_RTS;
	attr->port_num = qp->qp_num == 11 ? 0 : 1;
	attr->dest_qp_num = qp->qp_num == 9 ? 10 : 9;
	return 0;
}

namespace {
struct Provider {
	ibv_device device{};
	ibv_context context{};
	ibv_qp qp{};
	ibv_cq send{}, receive{};
	ibv_wc wc{};
	bool rejected = false;
	ibv_send_wr* reject_at = nullptr;
	ibv_recv_wr* bad_receive = nullptr;
	unsigned int submissions = 0;
	explicit Provider(unsigned number) {
		std::memcpy(device.name, "mlx5_0", 7);
		context.device = &device;
		qp.qp_context = this;
		qp.context = receive.context = send.context = &context;
		qp.send_cq = &send;
		qp.recv_cq = &receive;
		qp.qp_type = IBV_QPT_RC;
		qp.qp_num = wc.qp_num = number;
		wc.status = IBV_WC_SUCCESS;
		wc.opcode = IBV_WC_RECV;
		wc.byte_len = 512;
		receive.cq_context = send.cq_context = &wc;
		context.ops.post_send = [](ibv_qp* q, ibv_send_wr* wr, ibv_send_wr** bad) {
			auto& device = *static_cast<Provider*>(q->qp_context);
			++device.submissions;
			if (device.reject_at) {
				*bad = device.reject_at;
				return ENOSPC;
			}
			if (device.rejected) {
				*bad = wr;
				return EIO;
			}
			return 0;
		};
		context.ops.post_recv = [](ibv_qp* q, ibv_recv_wr*, ibv_recv_wr** bad) {
			*bad = static_cast<Provider*>(q->qp_context)->bad_receive;
			return *bad ? ENOSPC : 0;
		};
		context.ops.poll_cq = [](ibv_cq* cq, int, ibv_wc* completion) {
			*completion = *static_cast<ibv_wc*>(cq->cq_context);
			return 1;
		};
	}
};

auto tracker(Provider& provider, const char* host) {
	assert(setenv("ETRACE_HOST_ID", host, 1) == 0);
	auto state = std::unique_ptr<etrace_qp, decltype(&etrace_qp_close)>(etrace_qp_open(&provider.qp, 1, 3),
	                                                                    etrace_qp_close);
	assert(state);
	return state;
}
}  // namespace

int main() {
	int fd = socket(AF_UNIX, SOCK_DGRAM | SOCK_NONBLOCK, 0);
	sockaddr_un address{};
	address.sun_family = AF_UNIX;
	const auto* path = std::getenv("ETRACE_FACT_SOCKET");
	assert(path && std::strlen(path) < sizeof(address.sun_path));
	std::memcpy(address.sun_path, path, std::strlen(path) + 1);
	assert(fd >= 0 && bind(fd, reinterpret_cast<sockaddr*>(&address), sizeof(address)) == 0);
	auto read_local = [&] {
		char buffer[4096];
		auto bytes = recv(fd, buffer, sizeof(buffer), 0);
		assert(bytes > 0);
		return Json::parse(buffer, buffer + bytes);
	};
	Provider sender(9), receiver(10);
	sender.wc.opcode = IBV_WC_SEND;
	auto tx = tracker(sender, "node-1"), rx = tracker(receiver, "node-2");
	etrace_endpoint left{}, right{};
	assert(!etrace_qp_endpoint(tx.get(), &left) && !etrace_qp_endpoint(rx.get(), &right));
	assert(etrace_qp_connect_cm(tx.get(), nullptr, &right, 2, 1) == EINVAL);
#if __has_include(<rdma/rdma_cma.h>)
	{
		Provider missing(11);
		auto unknown = tracker(missing, "node-2");
		rdma_cm_id cm{};
		cm.qp = &missing.qp;
		cm.verbs = &missing.context;
		cm.port_num = 1;
		cm.ps = RDMA_PS_TCP;
		assert(etrace_qp_connect(unknown.get(), &left, 2, 1) == ENOTCONN);
		assert(etrace_qp_connect_cm(unknown.get(), &cm, &left, 2, 1) == ENOTCONN);
		assert(etrace_qp_connect_cm(tx.get(), &cm, &right, 2, 1) == ENOTCONN);
		cm.qp = &sender.qp;
		assert(etrace_qp_connect_cm(tx.get(), &cm, &right, 2, 1) == ENOTCONN);
		cm.verbs = &sender.context;
		cm.port_num = 2;
		assert(etrace_qp_connect_cm(tx.get(), &cm, &right, 2, 1) == ENOTCONN);
		cm.port_num = 1;
		auto wrong = right;
		++wrong.qp;
		assert(etrace_qp_connect_cm(tx.get(), &cm, &wrong, 2, 1) == ENOTCONN);
	}
#endif
	assert(etrace_qp_connect(tx.get(), &right, 0, 1));
	assert(etrace_qp_connect(tx.get(), &right, 2, 0));
	receiver.qp.recv_cq = receiver.qp.send_cq;
	assert(etrace_qp_connect(rx.get(), &left, 2, 1));
	receiver.qp.recv_cq = &receiver.receive;
	assert(!etrace_qp_connect(tx.get(), &right, 2, 1));
	assert(!etrace_qp_connect(rx.get(), &left, 2, 1));
	auto probe = +[](int device, uint32_t qp, uint64_t wr, etrace_receive_tag* tag) {
		if (device != 1 || qp != 10 || wr != 0)
			return -1;
		*tag = {9, "123:0:0:1:0:0"};
		return 0;
	};
	assert(!etrace_qp_profile_device(rx.get(), 1, probe));
	assert(etrace_qp_profile_device(rx.get(), 1, probe));

	ibv_sge scatter{};
	scatter.length = 512;
	ibv_send_wr send{}, *bad = nullptr;
	send.opcode = IBV_WR_SEND;
	send.send_flags = IBV_SEND_SIGNALED;
	send.sg_list = &scatter;
	send.num_sge = 1;
	ibv_recv_wr receive{}, *bad_recv = nullptr;
	receive.sg_list = &scatter;
	receive.num_sge = 1;
	ibv_wc completion{};
	etrace_segment segment{"wire", 0, 0, 512};
	etrace_post_receipt receipt{};
	etrace_transport_fact post{}, visible{}, consumed{};
	assert(!etrace_post_recv(rx.get(), &receive, &bad_recv));
	auto local_post = read_local();
	assert(!etrace_post_segment(tx.get(), &send, &bad, &segment, &receipt, &post));
	assert(read_local()["rdma"]["action"] == "POST");
	auto posted = Json::parse(post.json)["events"].at(0);
	assert(posted["host_id"] == "node-1" && posted["transfer_segment"]["proof"] == "posted");
	assert(posted["transfer_segment"]["transport"] == "RDMA");
	assert(posted["transfer_segment"]["wr_id"] == "0");
	assert(etrace_send_resume(tx.get(), &receipt));
	assert(etrace_poll_send(tx.get(), 1, &completion) == 1);
	auto send_completion = read_local();
	assert(send_completion["rdma"]["action"] == "COMPLETION");
	auto altered = receipt;
	++altered.sequence;
	assert(etrace_send_resume(tx.get(), &altered));
	altered = receipt;
	++altered.segment.bytes;
	assert(etrace_send_resume(tx.get(), &altered));
	altered = receipt;
	altered.destination[0] = 'z';
	assert(etrace_send_resume(tx.get(), &altered));
	assert(!etrace_send_resume(tx.get(), &receipt));
	auto send_resumed = read_local();
	assert(send_resumed["rdma"]["action"] == "WAITER_RESUME");
	assert(send_resumed["resources"] == send_completion["resources"]);
	assert(etrace_send_resume(tx.get(), &receipt));
	assert(posted["stamp"]["raw_ns"].is_string());
	assert(posted["transfer_segment"]["src"]["generation"].is_string());
	assert(etrace_remote_visible(rx.get(), &segment, &receipt, ETRACE_RECV_CQE, 1, &visible));
	assert(etrace_remote_consume(rx.get(), 1, &consumed));
	uint64_t generation = 0;
	assert(etrace_poll_recv(rx.get(), 1, &completion, &generation) == 1 && generation);
	auto completed = read_local();
	assert(completed["rdma"]["action"] == "COMPLETION");
	assert(completed["resources"] == local_post["resources"]);
	auto mismatch = segment;
	auto broken = receipt;
	++broken.connection_epoch;
	assert(etrace_remote_visible(rx.get(), &segment, &broken, ETRACE_RECV_CQE, generation, &visible));
	++mismatch.bytes;
	assert(etrace_remote_visible(rx.get(), &mismatch, &receipt, ETRACE_RECV_CQE, generation, &visible));
	mismatch = segment;
	++mismatch.channel;
	assert(etrace_remote_visible(rx.get(), &mismatch, &receipt, ETRACE_RECV_CQE, generation, &visible));
	assert(etrace_remote_visible(rx.get(), &segment, &receipt, ETRACE_WRITE_ACK, generation, &visible));
	assert(!etrace_remote_visible(rx.get(), &segment, &receipt, ETRACE_RECV_CQE, generation, &visible));
	auto received = Json::parse(visible.json)["events"].at(0);
	const auto visible_sequence = visible.sequence;
	if (std::getenv("ETRACE_TRANSPORT_EXPORT"))
		std::cout << post.json << '\n' << visible.json << '\n';
	assert(received["host_id"] == "node-2" && received["transfer_segment"]["proof"] == "recv_cqe");
	assert(received["transfer_segment"]["previous"] == posted["id"]);
	assert(received["resources"] == posted["resources"]);
	assert(etrace_remote_visible(rx.get(), &segment, &receipt, ETRACE_RECV_CQE, generation, &visible));
	assert(!etrace_remote_consume(rx.get(), visible_sequence, &consumed));
	auto resumed = read_local();
	assert(resumed["rdma"]["action"] == "WAITER_RESUME" && resumed["resources"] == completed["resources"]);
	auto applied = Json::parse(consumed.json)["events"].at(0);
	if (std::getenv("ETRACE_TRANSPORT_EXPORT"))
		std::cout << consumed.json << '\n';
	assert(applied["transfer_segment"]["previous"] == received["id"]);
	assert(applied["transfer_segment"]["proof"] == "consumed");
	auto linked = applied.at("resources").at(1);
	assert(linked.at("kind") == "rdma_wr");
	assert(linked.at("generation") == std::to_string(generation));
	assert(linked.at("opaque_id") == completed.at("resources").at(0).at("opaque_id"));
	assert(applied["resources"].back()["kind"] == "rdma_receive");
	receiver.wc.wr_id = receive.wr_id = 1;
	assert(etrace_remote_consume(rx.get(), 1, &consumed));
	for (auto op : {IBV_WR_RDMA_WRITE, IBV_WR_RDMA_READ, IBV_WR_RDMA_WRITE_WITH_IMM}) {
		send.opcode = op;
		sender.wc.opcode = op == IBV_WR_RDMA_READ ? IBV_WC_RDMA_READ : IBV_WC_RDMA_WRITE;
		++segment.segment;
		send.imm_data = htonl(segment.segment);
		assert(!etrace_post_segment(tx.get(), &send, &bad, &segment, &receipt, &post));
		read_local();
		assert(etrace_poll_send(tx.get(), 1, &completion) == 1);
		read_local();
		assert(receipt.wr_generation > 1);
		auto proof = op == IBV_WR_RDMA_READ ? ETRACE_READ_OBSERVED : ETRACE_WRITE_ACK;
		generation = 0;
		if (op == IBV_WR_RDMA_WRITE_WITH_IMM) {
			proof = ETRACE_IMMEDIATE_CQE;
			receiver.wc.opcode = IBV_WC_RECV_RDMA_WITH_IMM;
			receiver.wc.wc_flags = IBV_WC_WITH_IMM;
			receiver.wc.imm_data = send.imm_data;
			assert(!etrace_post_recv(rx.get(), &receive, &bad_recv));
			read_local();
			assert(etrace_poll_recv(rx.get(), 1, &completion, &generation) == 1 && generation);
			read_local();
		}
		assert(!etrace_remote_visible(rx.get(), &segment, &receipt, proof, generation, &visible));
		assert(!etrace_remote_consume(rx.get(), visible.sequence, &consumed));
		if (std::getenv("ETRACE_TRANSPORT_EXPORT"))
			std::cout << post.json << '\n' << visible.json << '\n' << consumed.json << '\n';
		if (generation)
			read_local();
	}
	struct Dispatch {
		etrace_post_receipt receipt{};
		bool called = false;
		int status = 0;
	} dispatch;
	auto decode = +[](void* context, const ibv_wc*, etrace_segment* seg, etrace_post_receipt* proof) {
		*proof = static_cast<Dispatch*>(context)->receipt;
		*seg = {"auto", 2, 1, 512};
		return 0;
	};
	auto consume = +[](void* context, const ibv_wc*) {
		auto& state = *static_cast<Dispatch*>(context);
		state.called = true;
		return state.status;
	};
	etrace_receive_result result{};
	send.opcode = IBV_WR_SEND;
	sender.wc.opcode = IBV_WC_SEND;
	receiver.wc.opcode = IBV_WC_RECV;
	receiver.wc.wc_flags = 0;
	for (int mode : {0, 1, 2}) {
		dispatch = {};
		dispatch.status = mode == 1 ? EIO : 0;
		segment = {"auto", 2, 1, 512};
		assert(!etrace_post_recv(rx.get(), &receive, &bad_recv));
		read_local();
		assert(!etrace_post_segment(tx.get(), &send, &bad, &segment, &dispatch.receipt, &post));
		read_local();
		assert(etrace_poll_send(tx.get(), 1, &completion) == 1);
		read_local();
		if (mode == 2)
			++dispatch.receipt.connection_epoch;
		assert(etrace_dispatch_recv(rx.get(), 1, &completion, &result, decode, consume, &dispatch) == 1);
		assert(dispatch.called && result.consumer_status == dispatch.status);
		assert((result.visible.sequence != 0) == (mode != 2));
		assert((result.consumed.sequence != 0) == (mode == 0));
		assert(!result.evidence_status == (mode == 0));
		read_local();
		auto resumed = read_local();
		if (!mode)
			assert(resumed["rdma"]["action"] == "WAITER_RESUME");
		else
			assert(resumed.contains("gap"));
	}
	ibv_send_wr chain[] = {send, send, send};
	etrace_segment segments[] = {{"one", 0, 1, 512}, {"two", 0, 2, 512}, {"three", 0, 3, 512}};
	etrace_post_receipt receipts[3]{};
	etrace_transport_fact posts[3]{};
	for (unsigned i = 0; i < 3; ++i) {
		chain[i].wr_id = 20 + i;
		chain[i].next = i == 2 ? nullptr : &chain[i + 1];
	}
	auto calls = sender.submissions;
	sender.reject_at = &chain[2];
	receipts[2].sequence = posts[2].sequence = 1;
	assert(etrace_post_segments(tx.get(), chain, &bad, 3, segments, receipts, posts) == ENOSPC);
	assert(bad == &chain[2] && sender.submissions == calls + 1);
	assert(!receipts[2].sequence && !posts[2].sequence);
	for (unsigned i = 0; i < 2; ++i) {
		assert(read_local()["rdma"]["action"] == "POST");
		assert(receipts[i].sequence == posts[i].sequence && receipts[i].wr_id == 20 + i);
		assert(Json::parse(posts[i].json)["events"][0]["transfer_segment"]["transfer_id"] ==
		       segments[i].transfer_id);
	}
	for (unsigned i = 0; i < 2; ++i) {
		receiver.wc.wr_id = receive.wr_id = 40 + i;
		assert(!etrace_post_recv(rx.get(), &receive, &bad_recv));
		read_local();
		etrace_receive_frame frame{receive.wr_id, segments[i], {}};
		assert(!etrace_encode_receipt(&receipts[i], &frame.receipt));
		if (i)
			frame.receipt.bytes[0] = 0;
		dispatch = {};
		assert(etrace_dispatch_frames(rx.get(), 1, &completion, &result, &frame, 1, consume, &dispatch) == 1);
		assert(dispatch.called && !result.consumer_status);
		assert((result.consumed.sequence != 0) == !i && (result.evidence_status == 0) == !i);
		assert(read_local()["rdma"]["action"] == "COMPLETION");
		assert(i ? read_local().contains("gap") : read_local()["rdma"]["action"] == "WAITER_RESUME");
	}
	sender.reject_at = nullptr;
	for (unsigned i = 0; i < 3; ++i)
		chain[i].wr_id += 10;
	assert(!etrace_post_segments(tx.get(), chain, &bad, 3, segments, receipts, posts));
	assert(sender.submissions == calls + 2);
	for (unsigned i = 0; i < 3; ++i)
		assert(receipts[i].sequence && read_local()["rdma"]["action"] == "POST");
	sender.reject_at = &send;
	assert(etrace_post_segments(tx.get(), chain, &bad, 3, segments, receipts, posts) == ENOSPC);
	assert(bad == &send && !receipts[0].sequence && !posts[1].sequence && read_local().contains("gap"));
	sender.reject_at = nullptr;
	ibv_recv_wr foreign{};
	receiver.bad_receive = &foreign;
	receive.wr_id = receiver.wc.wr_id = 50;
	assert(etrace_post_recv(rx.get(), &receive, &bad_recv) == ENOSPC && bad_recv == &foreign);
	assert(read_local().contains("gap"));
	assert(etrace_poll_recv(rx.get(), 1, &completion, &generation) == 1 && !generation);
	assert(read_local().contains("gap"));
	receiver.bad_receive = nullptr;
	sender.rejected = true;
	assert(etrace_post_segment(tx.get(), &send, &bad, &segment, &receipt, &post) == EIO);
	assert(bad == &send && !post.sequence && !receipt.wr_generation);
	sender.rejected = false;
	send.send_flags = 0;
	assert(!etrace_post_segment(tx.get(), &send, &bad, &segment, &receipt, &post));
	assert(!post.sequence && !receipt.wr_generation && read_local().contains("gap"));
	send.send_flags = IBV_SEND_SIGNALED;
	sender.wc.opcode = IBV_WC_RDMA_READ;
	assert(!etrace_post_segment(tx.get(), &send, &bad, &segment, &receipt, &post));
	assert(receipt.sequence && read_local()["rdma"]["action"] == "POST");
	assert(etrace_poll_send(tx.get(), 1, &completion) == 1 && completion.opcode == IBV_WC_RDMA_READ);
	assert(read_local()["rdma"]["action"] == "COMPLETION" && read_local().contains("gap"));
	assert(etrace_send_resume(tx.get(), &receipt));
	assert(!etrace_post_recv(rx.get(), &receive, &bad_recv));
	read_local();
	receiver.wc.status = IBV_WC_GENERAL_ERR;
	assert(etrace_poll_recv(rx.get(), 1, &completion, &generation) == 1 && !generation);
	assert(read_local()["rdma"]["outcome"] == "ERROR");
	assert(!etrace_post_recv(rx.get(), &receive, &bad_recv));
	read_local();
	assert(!etrace_post_recv(rx.get(), &receive, &bad_recv));
	assert(read_local().contains("gap"));
	receiver.wc.status = IBV_WC_SUCCESS;
	assert(etrace_poll_recv(rx.get(), 1, &completion, &generation) == 1 && !generation);
	assert(read_local().contains("gap"));
	close(fd);
}
