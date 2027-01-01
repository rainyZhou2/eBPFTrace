// SPDX-License-Identifier: Apache-2.0
#pragma once
#include <map>
#include <unordered_map>
#include "etrace_verbs.h"
#include "verbs_tracker.h"

struct etrace_qp {
	struct TaggedPost {
		uint64_t generation;
		etrace_receive_tag tag;
	};
	struct Received {
		etrace_receive_tag tag;
		uint32_t bytes;
		uint32_t immediate;
		uint64_t at;
		etrace_visibility proof;
	};
	struct Visible {
		etrace_receive_tag tag;
		etrace_post_receipt post;
		uint64_t generation;
	};
	struct Sent {
		uint64_t generation;
		ibv_wc_opcode expected;
		etrace_wire_receipt wire;
	};
	static constexpr size_t capacity = 16384;
	ibv_qp* qp;
	etrace::sdk::Publisher out{"etrace-rdma"};
	etrace::sdk::VerbsTracker tracker, receiver;
	etrace_endpoint local{}, peer{};
	uint64_t epoch = 0, sequence = 0, unknown = 0;
	int profile_device = -1;
	etrace_receive_probe probe = nullptr;
	std::unordered_map<uint64_t, TaggedPost> tags;
	std::unordered_map<uint64_t, Received> received;
	std::unordered_map<uint64_t, Visible> pending;
	std::map<uint64_t, uint64_t> peer_posts;
	std::unordered_map<uint64_t, Sent> sent;
	std::map<uint64_t, etrace_wire_receipt> completed_sends;
	uint64_t retired_through = 0;

	etrace_qp(ibv_qp* q, uint8_t port, uint64_t lifetime);
	void lost() noexcept {
		++unknown;
		out.gap(1, "rdma_unmatched_or_unsupported");
	}
};
