#include "agent/source/offcpu/budget.h"

#include <algorithm>
#include <cmath>

#include "platform/error.h"

namespace etrace::agent::offcpu {

namespace {

uint64_t millis(double ratio) {
	if (!(ratio > 0 && ratio <= 1024))
		throw Error("host_budget requires positive bounded offcpu CPU and BPF thresholds");
	return static_cast<uint64_t>(std::ceil(1000 * ratio));
}

uint32_t event_rate(const Options& options, Duration interval) {
	const auto& policy = options.policy;
	if (!policy.enabled || !(policy.target_event_rate > 0 && policy.target_event_rate <= UINT32_MAX))
		throw Error("host_budget requires an enabled offcpu policy with a bounded target_event_rate");
	const auto events = std::max<uint32_t>(options.max_events_per_interval, policy.max_events_per_interval);
	const auto window = static_cast<uint64_t>(interval.count());
	const auto per_second = 1 + (uint64_t{events} * 1000000000 - 1) / window;
	const auto rate = std::max(per_second, static_cast<uint64_t>(std::ceil(policy.target_event_rate)));
	if (rate < 2 || rate > UINT32_MAX)
		throw Error("offcpu requires separate nonzero ordinary and traced event rates");
	return static_cast<uint32_t>(rate);
}

}  // namespace

void apply_host_budget(std::span<Options> profiles, Duration interval, const policy::SessionResources& base) {
	if (profiles.empty())
		return;
	if (interval < 1s || base.map_bytes < profiles.size() || !base.events_per_second || !base.cpu_millis ||
	    !base.bpf_cpu_millis)
		throw Error("host_budget requires a valid collection interval and positive offcpu allowances");
	policy::SessionResources required;
	for (auto& options : profiles) {
		if (options.state_store == kStateTaskStorage)
			throw Error("host_budget cannot bound offcpu task_storage");
		const auto rate = event_rate(options, interval);
		// CPU is sampled once per process, while BPF program counters belong to individual objects.
		required.cpu_millis = std::max(required.cpu_millis, millis(options.policy.max_cpu_ratio));
		required += policy::SessionResources{.events_per_second = rate,
		                                     .bpf_cpu_millis = millis(options.policy.max_bpf_ratio)};
		if (auto reason = required.exceeds(base); !reason.empty())
			throw Error("offcpu exceeds host_budget.base." + std::string(reason));
		options.trace_rate = std::max<uint32_t>(1, rate / 4);
		options.stack_rate = rate - options.trace_rate;
		options.map_budget = base.map_bytes / profiles.size();
		options.state_store = kStateHash;
	}
}

}  // namespace etrace::agent::offcpu
