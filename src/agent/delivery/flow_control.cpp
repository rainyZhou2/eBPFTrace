#include "agent/delivery/flow_control.h"

#include <format>

#include "platform/error.h"

namespace etrace::agent::delivery {

// Room for the batch's field tag and length prefix in PushRequest and for the
// "/<n>" suffix of a part id.
constexpr size_t kPartSlack = 32;
// Field tag and length prefix of one sample or event.
constexpr size_t kItemSlack = 6;

// split packs the samples and events of a batch into requests of at most
// limit bytes. Parts get ids derived from the batch id, so a retry after a
// partial failure resends the same parts and the collector deduplicates
// them. Items that do not fit in a request on their own are counted in
// dropped.
std::vector<etrace::v1::PushRequest> split_batch(etrace::v1::Batch& full, size_t limit, size_t& dropped) {
	etrace::v1::Batch header;
	header.set_id(full.id());
	if (!full.evidence_job().empty() || full.resource().labels().contains("job_attempt")) {
		header.set_evidence_job(full.evidence_job());
		header.set_original_batch_id(full.original_batch_id().empty() ? full.id() : full.original_batch_id());
	}
	*header.mutable_resource() = full.resource();
	header.set_window_start_unix_nano(full.window_start_unix_nano());
	header.set_window_end_unix_nano(full.window_end_unix_nano());
	constexpr size_t kOffsetSlack = 6;
	const auto base = header.ByteSizeLong() + kPartSlack + (header.original_batch_id().empty() ? 0 : kOffsetSlack);

	std::vector<etrace::v1::PushRequest> parts;
	etrace::v1::PushRequest cur;
	size_t used = 0;
	auto flush = [&] {
		if (used == 0) {
			return;
		}
		cur.mutable_batch()->set_id(std::format("{}/{}", full.id(), parts.size()));
		parts.push_back(std::move(cur));
		cur = {};
		used = 0;
	};
	auto add = [&](auto& item, auto append) {
		size_t n = item.ByteSizeLong() + kItemSlack;
		if (base + n > limit) {
			if (!header.original_batch_id().empty())
				flush();
			dropped++;
			return;
		}
		if (base + used + n > limit) {
			flush();
		}
		if (used == 0) {
			*cur.mutable_batch() = header;
		}
		append(cur.mutable_batch())->Swap(&item);
		used += n;
	};
	for (auto& s : *full.mutable_offcpu()) {
		add(s, [](etrace::v1::Batch* p) { return p->add_offcpu(); });
	}
	uint32_t ordinal = full.event_offset();
	for (auto& e : *full.mutable_events()) {
		add(e, [ordinal](etrace::v1::Batch* part) {
			if (part->events().empty() && !part->original_batch_id().empty())
				part->set_event_offset(ordinal);
			return part->add_events();
		});
		++ordinal;
	}
	flush();
	return parts;
}

}  // namespace etrace::agent::delivery

namespace etrace::agent::delivery {
RecoveryBudget::RecoveryBudget(uint64_t bytes_per_second) : rate_(bytes_per_second) {
	if (!rate_ || rate_ > (1ULL << 32))
		throw Error("invalid recovery byte rate");
}

bool RecoveryBudget::ready(Clock::time_point now) {
	std::lock_guard lock(mutex_);
	return now >= next_;
}

bool RecoveryBudget::admit(Clock::time_point now, size_t bytes) {
	if (!bytes || bytes > (256ULL << 20) + UINT8_MAX)
		return false;
	const Duration cost(1 + (uint64_t(bytes) * 1000000000 - 1) / rate_);
	std::lock_guard lock(mutex_);
	if (now < next_ || now > Clock::time_point::max() - cost)
		return false;
	next_ = now + cost;
	charged_.fetch_add(bytes, std::memory_order_relaxed);
	return true;
}

Pressure FlowControl::update(Clock::time_point now, double pending, bool lost, bool emergency) {
	using namespace std::chrono_literals;
	if (emergency || state_ == Pressure::protected_stop)
		return state_ = Pressure::protected_stop;
	if (pending <= 0.8)
		high_ = {};
	else if (high_ == Clock::time_point{})
		high_ = now;
	if (pending >= 0.6 || lost)
		healthy_ = {};
	else if (healthy_ == Clock::time_point{})
		healthy_ = now;
	if (lost || pending > 0.9 || (pending > 0.8 && now - high_ >= 10s))
		return state_ = Pressure::degraded;
	if (pending >= 0.7 && state_ == Pressure::normal)
		return state_ = Pressure::throttle;
	if (healthy_ != Clock::time_point{} && now - healthy_ >= cooldown_) {
		healthy_ = now;
		state_ = state_ == Pressure::degraded ? Pressure::throttle : Pressure::normal;
	}
	return state_;
}
}  // namespace etrace::agent::delivery
