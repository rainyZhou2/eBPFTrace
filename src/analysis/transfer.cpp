#include "analysis/transfer.h"

#include <algorithm>
#include <charconv>
#include <format>
#include <set>
#include <tuple>

#include "core/causality/evidence.h"

namespace etrace::causality {
namespace {
using Transfer = v1::TransferSegment;

bool proven(const Transfer& t) {
	if (t.transport() != "RDMA" || t.outcome() != v1::SATISFIED || !t.exclusive_cq() || !t.signaled() ||
	    !t.has_wr_id() || !t.wr_generation() || !t.has_channel() || !t.has_segment())
		return false;
	if (t.stage() == Transfer::LOCAL_POST)
		return t.proof() == "posted";
	if (t.stage() == Transfer::REMOTE_CONSUME)
		return t.proof() == "consumed" || t.proof() == "application_ack";
	return (t.operation() == "SEND" && t.proof() == "recv_cqe") ||
	       (t.operation() == "WRITE_IMM" && t.proof() == "immediate_cqe") ||
	       (t.operation() == "WRITE" && t.proof() == "remote_protocol_ack") ||
	       (t.operation() == "READ" && t.proof() == "read_result_observed");
}

bool segment_size(const v1::Event& event, uint64_t bytes) {
	const auto& c = event.collective();
	bool seen = false;
	for (const auto& r : event.resources()) {
		if (r.kind() != "rdma_segment_bytes")
			continue;
		if (seen || !stable(r) || r.scope() != event.job_id() || r.generation() != c.membership_epoch() ||
		    r.opaque_id() != std::to_string(bytes) || c.phase() != v1::TRANSFER)
			return false;
		seen = true;
	}
	return bytes && (seen ? bytes <= c.bytes() : bytes == c.bytes());
}

bool receive_tag(const ResourceView& view, const v1::Event& from, const v1::Event& to, const v1::Identity& r) {
	const auto& c = to.collective();
	const auto& operation = from.transfer_segment().operation();
	const auto marker = [](const v1::Identity& value) { return value.kind() == "rdma_receive"; };
	if (to.provider() != "etrace-nccl" || to.contract_revision() != 1 ||
	    c.phase_origin() != "nccl_proxy_callback" || (operation != "SEND" && operation != "WRITE_IMM") ||
	    from.transfer_segment().proof() != "consumed" || std::ranges::count_if(from.resources(), marker) != 1 ||
	    !c.transport_id().empty() || c.connection_epoch() || !c.has_peer_rank() || c.phase() != v1::TRANSFER ||
	    r.scope() != to.job_id() || r.generation() != c.membership_epoch() || !has_resource(from, r) ||
	    view.events_for_resource(key(r)).size() != 2 || !std::ranges::any_of(to.resources(), [](const auto& value) {
		    return value.kind() == "rdma_segment_bytes";
	    }))
		return false;
	uint64_t token = 0;
	const auto& id = r.opaque_id();
	const auto parsed = std::from_chars(id.data(), id.data() + id.size(), token);
	return parsed.ec == std::errc{} && token &&
	       id == std::format("{}:{}:{}:{}:{}:{}", token, c.attempt(), c.peer_rank(), c.rank(), c.channel(),
	                         c.segment());
}

bool complete_chain(const ResourceView& view, const v1::Event& from, const v1::Identity& wire) {
	const auto& a = from.transfer_segment();
	const auto* visible = view.find_event(key(a.previous()));
	if (!visible || !visible->has_transfer_segment())
		return false;
	const auto* post = view.find_event(key(visible->transfer_segment().previous()));
	if (!post || !post->has_transfer_segment() || !has_resource(*visible, wire) || !has_resource(*post, wire) ||
	    !transfer_binding(view, *post, *visible, wire) || !transfer_binding(view, *visible, from, wire))
		return false;
	if (const auto* window = dynamic_cast<const Window*>(&view)) {
		if (window->incomplete_index)
			return false;
		for (auto* e : {post, visible, &from})
			if (window->gaps.contains(e->id().source_instance()) || !window->contains_interval(*e))
				return false;
	}
	for (auto pair : {std::pair{post, visible}, std::pair{visible, &from}}) {
		auto first = time_range(pair.first->stamp()), second = time_range(pair.second->stamp());
		if (!first || !second || first->earliest > second->latest)
			return false;
	}
	return true;
}

bool complete_receives(const ResourceView& view, const v1::Event& to) {
	const auto& c = to.collective();
	std::set<std::tuple<ResourceKey, uint64_t, uint64_t>> operations;
	std::set<std::string_view> markers;
	uint64_t bytes = 0;
	std::string_view source;
	for (const auto& r : to.resources()) {
		if (r.kind() != "rdma_receive")
			continue;
		const auto records = view.events_for_resource(key(r));
		if (records.size() != 2 || !markers.insert(r.opaque_id()).second || markers.size() > 16)
			return false;
		const auto& other = *(records.front() == &to ? records.back() : records.front());
		const auto& a = other.transfer_segment();
		const auto* wire = transfer_token(other);
		if (!wire || !proven(a) || a.stage() != Transfer::REMOTE_CONSUME || a.dst().scope() != to.host_id() ||
		    a.segment() != c.segment() || a.channel() != c.channel() || !receive_tag(view, other, to, r) ||
		    !complete_chain(view, other, *wire) ||
		    !operations.emplace(key(a.src()), a.wr_id(), a.wr_generation()).second ||
		    (!source.empty() && source != a.src().scope()) || a.bytes() > c.bytes() - bytes)
			return false;
		source = a.src().scope();
		bytes += a.bytes();
	}
	return !markers.empty() && segment_size(to, bytes);
}

}  // namespace

std::vector<v1::Dependency> transfer_dependencies(const Window& window, const v1::Event& event,
                                                  std::set<std::string>& reasons) {
	const auto& t = event.transfer_segment();
	if (!proven(t)) {
		reasons.insert("transport_unverified");
		return {};
	}
	if (t.stage() == Transfer::LOCAL_POST)
		return {};
	if (!window.scan_candidates())
		return {};
	const auto* r = transfer_token(event);
	if (!r || !window.find_event(key(t.previous()))) {
		reasons.insert("missing_remote_transfer");
		return {};
	}
	v1::Dependency d;
	d.set_relation(v1::RELATION_TRANSFER_PAIR);
	*d.mutable_prerequisite() = t.previous();
	*d.mutable_resource() = *r;
	return {d};
}

bool transfer_binding(const ResourceView& view, const v1::Event& from, const v1::Event& to, const v1::Identity& r) {
	const auto& a = from.transfer_segment();
	if (to.has_collective()) {
		const auto& c = to.collective();
		const auto* wire = transfer_token(from);
		if (!proven(a) || a.stage() != Transfer::REMOTE_CONSUME || a.dst().scope() != to.host_id() ||
		    !c.has_channel() || !c.has_segment() || c.channel() != a.channel() || c.segment() != a.segment() ||
		    c.role() != v1::CollectiveActivity::RECV || !wire || c.outcome() != v1::SATISFIED ||
		    (c.phase() != v1::TRANSFER && c.phase() != v1::DEVICE_COMPLETE) ||
		    (r.kind() == "rdma_receive" ? !receive_tag(view, from, to, r)
		                                : !segment_size(to, a.bytes()) || key(r) != key(*wire) ||
		                                          c.transport_id() != a.transfer_id() ||
		                                          c.connection_epoch() != a.connection_epoch()))
			return false;
		return r.kind() == "rdma_receive" ? complete_receives(view, to) : complete_chain(view, from, *wire);
	}
	const auto& b = to.transfer_segment();
	if (!proven(a) || !proven(b) || a.stage() + 1 != b.stage() || key(from.id()) != key(b.previous()) ||
	    a.transfer_id() != b.transfer_id() || a.connection_epoch() != b.connection_epoch() ||
	    key(a.src()) != key(b.src()) || key(a.dst()) != key(b.dst()) || a.direction() != b.direction() ||
	    a.operation() != b.operation() || a.channel() != b.channel() || a.segment() != b.segment() ||
	    a.bytes() != b.bytes() || a.wr_id() != b.wr_id() || a.wr_generation() != b.wr_generation() ||
	    !view.lifecycle_allows(from, a.src()) || !view.lifecycle_allows(to, b.dst()))
		return false;
	const auto events = view.events_for_resource(key(r));
	if (events.size() > 256)
		return false;
	const auto* window = dynamic_cast<const Window*>(&view);
	return std::ranges::none_of(events, [&](const auto* other) {
		if (window && !window->scan_candidates())
			return true;
		const auto& t = other->transfer_segment();
		return other != &from && other != &to && t.channel() == a.channel() && t.segment() == a.segment() &&
		       (t.stage() == a.stage() || t.stage() == b.stage());
	});
}
}  // namespace etrace::causality
