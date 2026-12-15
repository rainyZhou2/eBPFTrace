#include "verbs_tracker.h"
#include <unistd.h>
#include <format>

namespace etrace::sdk {
VerbsTracker::VerbsTracker(Publisher& out, std::string device, uint8_t port, uint32_t qp, uint64_t lifetime)
    : out_(out), key_(std::format("{}:{}:{}:qp{}:{}", out.instance(), device, port, qp, lifetime)), qp_(qp) {
	if (device.empty() || device.size() > 128 || !port || !qp || !lifetime)
		throw std::invalid_argument("invalid QP identity");
}
bool VerbsTracker::publish(uint64_t generation, uint64_t when, bool post, bool success) {
	Json rdma = {{"action", post ? "POST" : "COMPLETION"}};
	rdma["outcome"] = success ? "SATISFIED" : "ERROR";
	return out_.send({{"actor", out_.thread(getpid(), gettid())},
	                  {"resources", Json::array({identity("rdma_wr", key_, generation, out_.host())})},
	                  {"rdma", rdma}},
	                 when);
}
bool VerbsTracker::post(uint64_t id, uint64_t when) {
	auto it = inflight_.find(id);
	if (it != inflight_.end()) {
		it->second = 0;
		return false;
	}
	if (inflight_.size() >= 16384 || next_ == UINT64_MAX)
		return false;
	const auto generation = ++next_;
	inflight_.emplace(id, generation);
	return publish(generation, when, true, true);
}
bool VerbsTracker::complete(uint32_t qp, uint64_t id, bool success, uint64_t when) {
	if (qp != qp_)
		return false;
	auto it = inflight_.find(id);
	if (it == inflight_.end() || !it->second)
		return false;
	auto generation = it->second;
	inflight_.erase(it);
	return publish(generation, when, false, success);
}
}  // namespace etrace::sdk
