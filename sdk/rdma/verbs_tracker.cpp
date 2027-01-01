#include "verbs_tracker.h"
#include <unistd.h>
#include <stdexcept>

namespace etrace::sdk {
VerbsTracker::VerbsTracker(Publisher& out, std::string device, uint8_t port, uint32_t qp, uint64_t lifetime,
                           bool receive)
    : out_(out), key_(Json::array({out.instance(), device, port, qp, lifetime, receive}).dump()), qp_(qp) {
	if (device.empty() || device.size() > 128 || !port || !qp || !lifetime)
		throw std::invalid_argument("invalid QP identity");
}
Json VerbsTracker::resource(uint64_t generation) const {
	return identity("rdma_wr", key_, generation, out_.host());
}
bool VerbsTracker::publish(uint64_t generation, uint64_t when, std::string_view action, bool success) {
	Json rdma = {{"action", action}};
	rdma["outcome"] = success ? "SATISFIED" : "ERROR";
	return out_.send({{"actor", out_.thread(getpid(), gettid())},
	                  {"resources", Json::array({resource(generation)})},
	                  {"rdma", rdma}},
	                 when);
}
bool VerbsTracker::post(uint64_t id, uint64_t when, uint64_t* accepted) {
	auto it = inflight_.find(id);
	if (it != inflight_.end()) {
		it->second = 0;
		return false;
	}
	if (inflight_.size() >= 16384 || next_ == UINT64_MAX)
		return false;
	const auto generation = ++next_;
	inflight_.emplace(id, generation);
	if (!publish(generation, when, "POST", true))
		return false;
	if (accepted)
		*accepted = generation;
	return true;
}
bool VerbsTracker::complete(uint32_t qp, uint64_t id, bool success, uint64_t when, uint64_t* completed) {
	if (qp != qp_)
		return false;
	auto it = inflight_.find(id);
	if (it == inflight_.end() || !it->second)
		return false;
	auto generation = it->second;
	inflight_.erase(it);
	if (!publish(generation, when, "COMPLETION", success))
		return false;
	if (success && completed)
		*completed = generation;
	return true;
}
bool VerbsTracker::resume(uint64_t generation, uint64_t when) {
	return publish(generation, when, "WAITER_RESUME", true);
}
}  // namespace etrace::sdk
