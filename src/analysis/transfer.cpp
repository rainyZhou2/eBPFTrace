#include "analysis/transfer.h"

#include <algorithm>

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
		if (!proven(a) || a.stage() != Transfer::REMOTE_CONSUME || a.dst().scope() != to.host_id() ||
		    c.transport_id() != a.transfer_id() || c.connection_epoch() != a.connection_epoch() ||
		    !c.has_channel() || !c.has_segment() || c.channel() != a.channel() || c.segment() != a.segment() ||
		    c.role() != v1::CollectiveActivity::RECV || c.bytes() != a.bytes() ||
		    c.outcome() != v1::SATISFIED || (c.phase() != v1::TRANSFER && c.phase() != v1::DEVICE_COMPLETE) ||
		    r.kind() != "rdma_transfer" || r.generation() != a.connection_epoch() ||
		    r.opaque_id() != a.transfer_id() || r.scope() != to.job_id())
			return false;
		const auto* visible = view.find_event(key(a.previous()));
		if (!visible || !visible->has_transfer_segment())
			return false;
		const auto* post = view.find_event(key(visible->transfer_segment().previous()));
		if (!post || !post->has_transfer_segment() || !has_resource(*visible, r) || !has_resource(*post, r) ||
		    !transfer_binding(view, *post, *visible, r) || !transfer_binding(view, *visible, from, r))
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
	return std::ranges::none_of(events, [&](const auto* other) {
		const auto& t = other->transfer_segment();
		return other != &from && other != &to && t.channel() == a.channel() && t.segment() == a.segment() &&
		       (t.stage() == a.stage() || t.stage() == b.stage());
	});
}
}  // namespace etrace::causality
