#include "stream_order.h"
#include <algorithm>

namespace etrace::sdk {
namespace {
template <typename Table, typename Pending>
void insert_ticket(Table& table, std::deque<uint32_t>& order, uint32_t id, typename Table::mapped_type ticket,
                   Pending pending, std::atomic<uint64_t>& lost) {
	// Callers reject duplicate ids under the tracker lock. Keep the FIFO and index
	// paired even if allocating a new bucket or a deque block fails.
	order.push_back(id);
	try {
		if (order.size() <= StreamOrderTracker::kMaxCorrelations) {
			table.emplace(id, ticket);
			return;
		}
		auto node = table.extract(order.front());
		order.pop_front();
		if (pending(node.mapped()))
			++lost;
		node.key() = id;
		node.mapped() = ticket;
		table.insert(std::move(node));
	} catch (...) {
		order.pop_back();
		throw;
	}
}
}  // namespace

StreamOrderTracker::StreamOrderTracker() {
	constexpr size_t initial_capacity = 1024;
	tickets_.reserve(initial_capacity);
	markers_.reserve(initial_capacity);
}

void StreamOrderTracker::retire_observations() noexcept {
	std::lock_guard lock(mu_);
	observations_closed_ = true;
	observations_.clear();
}

uint64_t StreamOrderTracker::begin_observation() noexcept {
	std::lock_guard lock(mu_);
	if (observations_closed_)
		return 0;
	const auto thread = std::this_thread::get_id();
	try {
		if (observations_.size() >= kMaxPendingSyncs && !observations_.contains(thread))
			return 0;
		auto& stack = observations_[thread];
		if (stack.size() >= 16)
			return 0;
		stack.push_back({++serial_});
		return serial_;
	} catch (...) {
		observations_.erase(thread);
		++lost_;
		return 0;
	}
}

std::optional<StreamOrderTracker::SubmissionScope> StreamOrderTracker::end_observation(uint64_t token) noexcept {
	std::lock_guard lock(mu_);
	auto it = observations_.find(std::this_thread::get_id());
	if (it == observations_.end())
		return {};
	const auto state = it->second.back();
	if (state.token != token) {
		observations_.erase(it);
		++lost_;
		return {};
	}
	it->second.pop_back();
	if (it->second.empty())
		observations_.erase(it);
	const auto& scope = state.scope;
	if (state.ambiguous || !scope.generation)
		return {};
	auto stream = streams_.find({scope.context, scope.stream});
	if (stream == streams_.end() || stream->second.generation != scope.generation || stream->second.poisoned ||
	    stream->second.capturing)
		return {};
	return scope;
}

StreamOrderTracker::StreamState* StreamOrderTracker::ensure_stream_locked(uint32_t context, uint32_t stream) noexcept {
	if (!context || stream == UINT32_MAX)
		return nullptr;
	const StreamKey key{context, stream};
	auto it = streams_.find(key);
	if (it != streams_.end())
		return &it->second;
	if (streams_.size() >= kMaxStreams) {
		++lost_;
		return nullptr;
	}
	try {
		return &streams_.emplace(key, StreamState{}).first->second;
	} catch (...) {
		++lost_;
		return nullptr;
	}
}

void StreamOrderTracker::on_capture_begin(uint32_t context, uint32_t stream) noexcept {
	std::lock_guard lock(mu_);
	if (auto* st = ensure_stream_locked(context, stream))
		st->capturing = true;
}

void StreamOrderTracker::on_capture_end(uint32_t context, uint32_t stream) noexcept {
	std::lock_guard lock(mu_);
	if (auto* st = ensure_stream_locked(context, stream))
		st->capturing = false;
}

uint64_t StreamOrderTracker::begin_sync(uint32_t context, std::optional<uint32_t> stream) noexcept {
	std::lock_guard lock(mu_);
	if (!context || stream == UINT32_MAX || pending_.size() >= kMaxPendingSyncs) {
		++lost_;
		return 0;
	}
	try {
		const uint64_t token = ++serial_;
		pending_.emplace(token, SyncTicket{context, stream});
		return token;
	} catch (...) {
		++lost_;
		return 0;
	}
}

void StreamOrderTracker::finish_sync(uint64_t token, bool succeeded, uint32_t context,
                                     std::optional<uint32_t> stream) noexcept {
	std::lock_guard lock(mu_);
	const auto it = pending_.find(token);
	if (it == pending_.end()) {
		++lost_;
		return;
	}
	const bool matches = it->second.context == context && it->second.stream == stream;
	pending_.erase(it);
	if (!matches)
		++lost_;
	if (!matches || !succeeded)
		return;

	// A command accepted during the call invalidates a claim about the full prefix.
	for (auto pos = streams_.lower_bound({context, stream.value_or(0)});
	     pos != streams_.end() && pos->first.first == context && (!stream || *stream == pos->first.second); ++pos) {
		auto& state = pos->second;
		if (state.last_commit < token && state.sequence == state.committed_sequence)
			state.synced_sequence = state.sequence;
	}
}

uint64_t StreamOrderTracker::pending_syncs() const noexcept {
	std::lock_guard lock(mu_);
	return pending_.size();
}

uint64_t StreamOrderTracker::on_stream_destroy(uint32_t context, uint32_t stream) noexcept {
	std::lock_guard lock(mu_);
	auto* st = ensure_stream_locked(context, stream);
	if (!st)
		return 0;
	const uint64_t destroyed = st->generation;
	*st = StreamState{.generation = destroyed + 1, .last_commit = ++serial_};
	return destroyed;
}

void StreamOrderTracker::record_enter_locked(uint32_t correlation, uint32_t context, uint32_t stream,
                                             bool is_graph) noexcept {
	if (!correlation || !context || stream == UINT32_MAX) {
		++lost_;
		return;
	}
	if (auto it = tickets_.find(correlation); it != tickets_.end()) {
		auto& t = it->second;
		if (t.context != context || t.stream != stream || t.is_graph != is_graph || t.committed) {
			t.aborted = true;
			++lost_;
		}
		return;
	}
	auto* st = ensure_stream_locked(context, stream);
	if (!st) {
		return;
	}
	if (st->capturing)
		return;
	try {
		const uint64_t seq = ++st->sequence;
		const bool prev_synced = (seq > 1 && !st->poisoned && st->synced_sequence >= seq - 1);
		insert_ticket(
		        tickets_, order_, correlation,
		        Ticket{context, stream, st->generation, seq, is_graph, prev_synced},
		        [](const Ticket& old) { return !old.consumed && !old.aborted; }, lost_);
	} catch (...) {
		st->poisoned = true;
		++lost_;
	}
}

void StreamOrderTracker::on_enqueue_enter(uint32_t correlation, uint32_t context, uint32_t stream,
                                          bool is_graph) noexcept {
	std::lock_guard lock(mu_);
	record_enter_locked(correlation, context, stream, is_graph);
}

void StreamOrderTracker::on_enqueue_exit(uint32_t correlation, bool succeeded, uint32_t context, uint32_t stream,
                                         bool is_graph) noexcept {
	std::lock_guard lock(mu_);
	auto it = tickets_.find(correlation);
	if (!observations_.empty()) {
		auto active = observations_.find(std::this_thread::get_id());
		if (active != observations_.end()) {
			for (auto& frame : active->second) {
				if (!succeeded || it == tickets_.end() || it->second.aborted ||
				    it->second.context != context || it->second.stream != stream ||
				    it->second.is_graph != is_graph) {
					frame.ambiguous = true;
					continue;
				}
				const SubmissionScope current{context, stream, it->second.generation};
				frame.ambiguous |= frame.scope.generation && frame.scope != current;
				frame.scope = current;
			}
		}
	}
	if (it == tickets_.end())
		return;
	auto& t = it->second;
	if (t.aborted || t.committed)
		return;
	auto sit = streams_.find({t.context, t.stream});
	if (sit == streams_.end() || sit->second.generation != t.generation || t.context != context ||
	    t.stream != stream || t.is_graph != is_graph) {
		t.aborted = true;
		++lost_;
		return;
	}
	auto& state = sit->second;
	if (!succeeded) {
		t.aborted = true;
		if (state.sequence == t.sequence)
			--state.sequence;
		else {
			state.poisoned = true;
			++lost_;
		}
		return;
	}
	t.committed = true;
	if (state.committed_sequence + 1 != t.sequence) {
		state.poisoned = true;
		++lost_;
	}
	state.committed_sequence = t.sequence;
	state.last_commit = ++serial_;
}

void StreamOrderTracker::record_marker_locked(uint32_t correlation, uint32_t context, uint32_t stream) noexcept {
	if (!correlation || !context || stream == UINT32_MAX) {
		++lost_;
		return;
	}
	if (auto it = markers_.find(correlation); it != markers_.end()) {
		auto& m = it->second;
		if (m.context != context || m.stream != stream || m.committed) {
			m.aborted = true;
			++lost_;
		}
		return;
	}
	auto* st = ensure_stream_locked(context, stream);
	if (!st || st->capturing)
		return;
	try {
		const uint64_t prefix = st->sequence;
		const bool prev_synced = (prefix > 0 && !st->poisoned && st->synced_sequence >= prefix);
		insert_ticket(
		        markers_, marker_order_, correlation,
		        MarkerTicket{context, stream, st->generation, prefix, prev_synced},
		        [](const MarkerTicket& old) { return !old.aborted && !old.committed; }, lost_);
	} catch (...) {
		st->poisoned = true;
		++lost_;
	}
}

void StreamOrderTracker::on_marker_enter(uint32_t correlation, uint32_t context, uint32_t stream) noexcept {
	std::lock_guard lock(mu_);
	record_marker_locked(correlation, context, stream);
}

void StreamOrderTracker::on_marker_exit(uint32_t correlation, bool succeeded, uint32_t context,
                                        uint32_t stream) noexcept {
	std::lock_guard lock(mu_);
	if (auto it = markers_.find(correlation); it != markers_.end()) {
		auto& m = it->second;
		auto live = streams_.find({m.context, m.stream});
		if (m.context != context || m.stream != stream || live == streams_.end() ||
		    live->second.generation != m.generation) {
			m.aborted = true;
			++lost_;
		}
		m.aborted |= !succeeded;
		m.committed = !m.aborted;
	}
}

bool StreamOrderTracker::has_correlation(uint32_t correlation) const noexcept {
	if (!correlation)
		return false;
	std::lock_guard lock(mu_);
	if (auto it = tickets_.find(correlation); it != tickets_.end() && !it->second.aborted)
		return true;
	auto marker = markers_.find(correlation);
	return marker != markers_.end() && !marker->second.aborted;
}

StreamOrderTracker::ResolvedMarker StreamOrderTracker::resolve_marker(uint32_t correlation, uint32_t context,
                                                                      uint32_t stream) const noexcept {
	std::lock_guard lock(mu_);
	auto it = markers_.find(correlation);
	if (it == markers_.end())
		return {0, std::nullopt, false};
	const auto& m = it->second;
	if (!m.committed || m.aborted || m.context != context || m.stream != stream)
		return {0, std::nullopt, false};
	if (auto sit = streams_.find({context, stream}); sit != streams_.end() && sit->second.poisoned)
		return {m.generation, std::nullopt, false};
	return {m.generation, m.prefix, m.prev_synced};
}

void StreamOrderTracker::register_nccl_scope(uint64_t scope_id, const uint64_t* tokens, size_t count) noexcept {
	if (!scope_id || !tokens || !count)
		return;
	std::lock_guard lock(mu_);
	try {
		while (nccl_scopes_.size() >= kMaxCorrelations && !nccl_scope_order_.empty()) {
			nccl_scopes_.erase(nccl_scope_order_.front());
			nccl_scope_order_.pop_front();
		}
		auto& dst = nccl_scopes_[scope_id];
		if (dst.empty())
			nccl_scope_order_.push_back(scope_id);
		dst.assign(tokens, tokens + std::min<size_t>(count, 64));
	} catch (...) {
		++lost_;
	}
}

std::vector<uint64_t> StreamOrderTracker::nccl_tokens(uint64_t scope_id) const noexcept {
	if (!scope_id)
		return {};
	std::lock_guard lock(mu_);
	auto it = nccl_scopes_.find(scope_id);
	if (it == nccl_scopes_.end())
		return {};
	try {
		return it->second;
	} catch (...) {
		++lost_;
		return {};
	}
}

StreamOrderTracker::ResolvedOrder StreamOrderTracker::consume(uint32_t correlation, uint32_t context, uint32_t stream,
                                                              bool is_graph_activity, uint32_t node_graph_id) noexcept {
	std::lock_guard lock(mu_);
	auto it = tickets_.find(correlation);
	if (it == tickets_.end() || it->second.aborted || !it->second.committed || it->second.context != context ||
	    it->second.stream != stream)
		return {0, std::nullopt, false};
	auto& t = it->second;
	if ((t.is_graph && !is_graph_activity) || (!t.is_graph && node_graph_id != 0) || t.consumed)
		return {t.generation, std::nullopt, false};
	if (auto sit = streams_.find({context, stream}); sit != streams_.end() && sit->second.poisoned)
		return {t.generation, std::nullopt, false};
	t.consumed = true;
	return {t.generation, t.sequence, t.prev_synced};
}

}  // namespace etrace::sdk
