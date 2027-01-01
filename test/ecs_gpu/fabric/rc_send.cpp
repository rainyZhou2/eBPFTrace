// SPDX-License-Identifier: Apache-2.0
// One isolated CM connection. Only the authenticated controller relays endpoints and receipts.
#include "etrace_verbs.h"

#include <arpa/inet.h>
#include <poll.h>
#include <rdma/rdma_cma.h>
#include <algorithm>
#include <array>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <cstring>
#include <fstream>
#include <iostream>
#include <memory>
#include <nlohmann/json.hpp>
#include <stdexcept>
#include <string_view>
#include <thread>

namespace {
using Json = nlohmann::json;
using namespace std::chrono_literals;
using Block = std::array<uint8_t, 4096>;
constexpr uint64_t send_id = 1729;
constexpr uint64_t recv_id = 1730;

void check(bool ok, const char* operation) {
	if (!ok)
		throw std::runtime_error(operation);
}

void emit(const char* kind, Json detail = Json::object()) {
	detail["kind"] = kind;
	std::cout << detail.dump() << std::endl;
	check(std::cout.good(), "controller output");
}

Json input(const char* kind) {
	std::array<char, 4096> line{};
	check(bool(std::cin.getline(line.data(), line.size())), "controller input");
	auto data = Json::parse(line.data());
	check(data.at("kind") == kind, "unexpected controller reply");
	return data;
}

template <auto release, class T>
auto own(T* value, const char* operation) {
	check(value != nullptr, operation);
	return std::unique_ptr<T, decltype(release)>(value, release);
}

sockaddr_in address(const char* text, uint16_t port) {
	sockaddr_in out{};
	out.sin_family = AF_INET;
	out.sin_port = htons(port);
	check(inet_pton(AF_INET, text, &out.sin_addr) == 1, "invalid address");
	auto value = ntohl(out.sin_addr.s_addr);
	check((value >> 24) == 10 || (value >> 20) == 0xac1 || (value >> 16) == 0xc0a8, "private IPv4 required");
	return out;
}

rdma_cm_id* await_event(rdma_event_channel* channel, rdma_cm_event_type expected, rdma_cm_id* id) {
	pollfd ready{channel->fd, POLLIN, 0};
	check(poll(&ready, 1, 10000) == 1 && (ready.revents & POLLIN), "CM event timeout");
	rdma_cm_event* raw = nullptr;
	check(!rdma_get_cm_event(channel, &raw), "rdma_get_cm_event");
	auto event = own<rdma_ack_cm_event>(raw, "CM event");
	auto* result = event->id;
	if (event->status || event->event != expected ||
	    (expected == RDMA_CM_EVENT_CONNECT_REQUEST ? event->listen_id : event->id) != id) {
		std::cerr << "CM event " << rdma_event_str(event->event) << " status " << event->status << '\n';
		throw std::runtime_error("unexpected CM event");
	}
	return result;
}

template <size_t N>
void field(char (&dst)[N], const std::string& text) {
	check(!text.empty() && text.size() < N && text.find('\0') == std::string::npos, "invalid field");
	std::copy(text.begin(), text.end(), dst);
}

void exchange(etrace_qp* tracker, rdma_cm_id* id, uint64_t epoch) {
	etrace_endpoint self{}, peer{};
	check(!etrace_qp_endpoint(tracker, &self), "local endpoint");
	ibv_qp_attr attr{};
	ibv_qp_init_attr init{};
	int rc = ibv_query_qp(id->qp, &attr, IBV_QP_STATE | IBV_QP_DEST_QPN | IBV_QP_PORT, &init);
	ibv_device_attr device{};
	ibv_port_attr port{};
	const int device_rc = ibv_query_device(id->verbs, &device);
	const int port_rc = ibv_query_port(id->verbs, id->port_num, &port);
	emit("endpoint", {{"host", self.host},
	                  {"instance", self.instance},
	                  {"lifetime", self.lifetime},
	                  {"qp", self.qp},
	                  {"port", self.port},
	                  {"query_rc", rc},
	                  {"state", int(attr.qp_state)},
	                  {"dest_qpn", attr.dest_qp_num},
	                  {"qp_port", attr.port_num},
	                  {"cm_port", id->port_num},
	                  {"device_rc", device_rc},
	                  {"port_rc", port_rc},
	                  {"port_count", device.phys_port_cnt},
	                  {"state_port", int(port.state)},
	                  {"link_layer", int(port.link_layer)}});
	const auto data = input("endpoint");
	field(peer.host, data.at("host").get<std::string>());
	field(peer.instance, data.at("instance").get<std::string>());
	peer.lifetime = data.at("lifetime").get<uint64_t>();
	peer.qp = data.at("qp").get<uint32_t>();
	peer.port = data.at("port").get<uint8_t>();
	rc = etrace_qp_connect_cm(tracker, id, &peer, epoch, 1);
	if (rc) {
		std::cerr << "etrace_qp_connect status " << rc << '\n';
		throw std::runtime_error("unverified QP binding");
	}
}

struct Transfer {
	etrace_qp* tracker;
	ibv_sge sge;
	etrace_segment segment{};
	std::ofstream facts{"transfer.jsonl"};

	void record(const etrace_transport_fact& fact) {
		check(fact.sequence && fact.json[0], "missing transport fact");
		facts << fact.json << std::endl;
		check(facts.good(), "transport fact output");
	}

	template <class Poll>
	void poll_one(ibv_wc& wc, Poll next) {
		const auto end = std::chrono::steady_clock::now() + 8s;
		while (std::chrono::steady_clock::now() < end) {
			int count = next();
			check(count >= 0, "CQ poll");
			if (count) {
				check(count == 1 && wc.status == IBV_WC_SUCCESS, "failed CQ completion");
				return;
			}
			std::this_thread::sleep_for(100us);
		}
		throw std::runtime_error("CQ completion deadline");
	}

	void send() {
		input("posted");
		ibv_send_wr wr{}, *bad = nullptr;
		wr.wr_id = send_id;
		wr.opcode = IBV_WR_SEND;
		wr.send_flags = IBV_SEND_SIGNALED;
		wr.sg_list = &sge;
		wr.num_sge = 1;
		etrace_post_receipt receipt{};
		etrace_transport_fact post{};
		check(!etrace_post_segment(tracker, &wr, &bad, &segment, &receipt, &post), "post SEND");
		record(post);
		etrace_wire_receipt wire{};
		check(!etrace_encode_receipt(&receipt, &wire), "encode receipt");
		emit("receipt", {{"bytes", wire.bytes}});
		ibv_wc wc{};
		poll_one(wc, [&] { return etrace_poll_send(tracker, 1, &wc); });
		check(wc.wr_id == send_id && wc.opcode == IBV_WC_SEND && !etrace_send_resume(tracker, &receipt),
		      "sender resume");
	}

	void receive(const Block& expected) {
		ibv_recv_wr wr{}, *bad = nullptr;
		wr.wr_id = recv_id;
		wr.sg_list = &sge;
		wr.num_sge = 1;
		check(!etrace_post_recv(tracker, &wr, &bad), "post RECV");
		emit("posted");
		etrace_receive_frame frame{};
		frame.receive_wr_id = recv_id;
		frame.expected = segment;
		const auto bytes = input("receipt").at("bytes");
		check(bytes.is_array() && bytes.size() == sizeof(frame.receipt.bytes), "receipt size");
		for (size_t i = 0; i < bytes.size(); ++i) {
			check(bytes[i].is_number_unsigned() && bytes[i] <= 255, "receipt byte");
			frame.receipt.bytes[i] = bytes[i].get<uint8_t>();
		}
		struct Consume {
			const Block& expected;
			const uint8_t* actual;
		} ctx{expected, reinterpret_cast<const uint8_t*>(sge.addr)};
		const auto consume = +[](void* opaque, const ibv_wc* result) noexcept {
			auto& data = *static_cast<Consume*>(opaque);
			if (result->wr_id != recv_id || result->opcode != IBV_WC_RECV ||
			    result->byte_len != data.expected.size())
				return EINVAL;
			return std::memcmp(data.actual, data.expected.data(), data.expected.size()) == 0 ? 0 : EIO;
		};
		ibv_wc wc{};
		etrace_receive_result result{};
		poll_one(wc,
		         [&] { return etrace_dispatch_frames(tracker, 1, &wc, &result, &frame, 1, consume, &ctx); });
		check(!result.consumer_status && !result.evidence_status, "payload or receipt mismatch");
		record(result.visible);
		record(result.consumed);
	}
};

void run(bool sender, sockaddr_in local, sockaddr_in remote, const std::string& hca) {
	auto start = input("start");
	auto epoch = start.at("epoch").get<uint64_t>();
	auto token = start.at("token").get<std::string>();
	check(token.size() == 32 && epoch, "run identity");
	auto channel = own<rdma_destroy_event_channel>(rdma_create_event_channel(), "event channel");
	rdma_cm_id* raw = nullptr;
	check(!rdma_create_id(channel.get(), &raw, nullptr, RDMA_PS_TCP), "rdma_create_id");
	auto conn = own<rdma_destroy_id>(raw, "CM endpoint");
	decltype(conn) listener(nullptr, rdma_destroy_id);
	auto* src = reinterpret_cast<sockaddr*>(&local);
	auto* dst = reinterpret_cast<sockaddr*>(&remote);
	if (sender) {
		check(!rdma_resolve_addr(conn.get(), src, dst, 5000), "rdma_resolve_addr");
		await_event(channel.get(), RDMA_CM_EVENT_ADDR_RESOLVED, conn.get());
		check(!rdma_resolve_route(conn.get(), 5000), "rdma_resolve_route");
		await_event(channel.get(), RDMA_CM_EVENT_ROUTE_RESOLVED, conn.get());
	} else {
		listener = std::move(conn);
		check(!rdma_bind_addr(listener.get(), src) && !rdma_listen(listener.get(), 1), "private listener");
		emit("listening");
		conn.reset(await_event(channel.get(), RDMA_CM_EVENT_CONNECT_REQUEST, listener.get()));
	}
	check(conn && conn->verbs && conn->port_num == 1 && hca == ibv_get_device_name(conn->verbs->device),
	      "wrong HCA or port");
	auto* peer = reinterpret_cast<sockaddr_in*>(rdma_get_peer_addr(conn.get()));
	check(peer && peer->sin_family == AF_INET && peer->sin_addr.s_addr == remote.sin_addr.s_addr,
	      "unexpected remote address");
	auto pd = own<ibv_dealloc_pd>(ibv_alloc_pd(conn->verbs), "alloc PD");
	auto tx = own<ibv_destroy_cq>(ibv_create_cq(conn->verbs, 4, nullptr, nullptr, 0), "send CQ");
	auto rx = own<ibv_destroy_cq>(ibv_create_cq(conn->verbs, 4, nullptr, nullptr, 0), "recv CQ");
	Block expected{}, block{};
	for (size_t i = 0; i < block.size(); ++i)
		expected[i] = static_cast<uint8_t>(token[i % token.size()] + i);
	if (sender)
		block = expected;
	auto mr =
	        own<ibv_dereg_mr>(ibv_reg_mr(pd.get(), block.data(), block.size(), IBV_ACCESS_LOCAL_WRITE), "register");
	ibv_qp_init_attr attr{};
	attr.send_cq = tx.get();
	attr.recv_cq = rx.get();
	attr.qp_type = IBV_QPT_RC;
	attr.cap.max_send_wr = attr.cap.max_recv_wr = 4;
	attr.cap.max_send_sge = attr.cap.max_recv_sge = 1;
	check(!rdma_create_qp(conn.get(), pd.get(), &attr), "create RC QP");
	auto queue = own<rdma_destroy_qp>(conn.get(), "QP owner");
	rdma_conn_param params{};
	params.initiator_depth = params.responder_resources = 1;
	params.retry_count = params.rnr_retry_count = 3;
	check(!(sender ? rdma_connect(conn.get(), &params) : rdma_accept(conn.get(), &params)), "connect RC QP");
	await_event(channel.get(), RDMA_CM_EVENT_ESTABLISHED, conn.get());
	auto tracker = own<etrace_qp_close>(etrace_qp_open(conn->qp, conn->port_num, epoch), "open tracker");
	exchange(tracker.get(), conn.get(), epoch);
	Transfer transfer{tracker.get(), {reinterpret_cast<uintptr_t>(block.data()), uint32_t(block.size()), mr->lkey}};
	field(transfer.segment.transfer_id, token);
	transfer.segment.bytes = block.size();
	if (sender)
		transfer.send();
	else
		transfer.receive(expected);
	check(!etrace_qp_dropped(tracker.get()), "dropped SDK evidence");
	std::ofstream payload("payload.bin", std::ios::binary);
	payload.write(reinterpret_cast<const char*>(block.data()), block.size());
	payload.close();
	check(payload.good(), "payload output");
	emit("done", {{"bytes", block.size()}, {"dropped", 0}});
	input("finish");
	if (sender)
		check(!rdma_disconnect(conn.get()), "disconnect RC QP");
	await_event(channel.get(), RDMA_CM_EVENT_DISCONNECTED, conn.get());
}
}  // namespace

int main(int argc, char** argv) {
	try {
		check(argc == 6, "expected send|recv LOCAL_IP REMOTE_IP PORT HCA");
		bool sender = std::string_view(argv[1]) == "send";
		check(sender || std::string_view(argv[1]) == "recv", "invalid role");
		uint16_t port{};
		const auto* end = argv[4] + std::strlen(argv[4]);
		auto result = std::from_chars(argv[4], end, port);
		check(result.ec == std::errc() && result.ptr == end && port >= 1024, "invalid port");
		run(sender, address(argv[2], sender ? 0 : port), address(argv[3], sender ? port : 0), argv[5]);
		return 0;
	} catch (const std::exception& error) {
		std::cerr << error.what() << " errno=" << errno << '\n';
		return 1;
	}
}
