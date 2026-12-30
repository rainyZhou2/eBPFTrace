#pragma once

#include <chrono>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>

#include "core/causality/contracts.h"

namespace etrace::agent::linux_source {

struct ProgramTimings {
	struct Counter {
		uint64_t runs, runtime_ns;
	};
	uint64_t sample_ns = 0;
	std::map<uint32_t, Counter> programs;
	std::optional<uint64_t> cpu_ppm(const ProgramTimings& previous) const;
};

struct Usage {
	uint64_t bpf_runtime_ns = 0;
	uint64_t map_bytes = 0;
	double ring_saturation = 0;
	uint64_t sample_ns = 0;
	bool bpf_runtime_known = false;
	std::optional<double> runtime_ratio(const Usage& previous) const;
};

// Scoped to one authenticated agent instance. Only task-attributable probes
// with kernel-side filters can share the attachment.
class ProbePool {
public:
	static bool compatible(std::span<const std::string> probes);
	size_t subscribers() const;

private:
	friend class Source;
	struct Attachment;
	std::shared_ptr<Attachment> acquire(const causality::SourceConfig& cfg, uint64_t map_budget);
	mutable std::mutex mutex_;
	std::weak_ptr<Attachment> active_;
	bool loading_ = false;
};

// The sink must outlive stop() and must not call start or stop from its callback.
class Source final : public causality::IEventSource {
public:
	explicit Source(uint32_t target_pid, uint64_t map_budget = 0, std::shared_ptr<ProbePool> pool = {});
	~Source() override;
	causality::CapabilitySet capabilities() const override;
	Usage usage() const;
	bool healthy() const;
	void grant_deadline(std::chrono::steady_clock::time_point deadline);
	void delivery_limit(uint32_t events_per_second);
	std::map<std::string, ProgramTimings> program_timings() const;
	causality::Status start(const causality::SourceConfig& cfg, causality::IEventSink& sink) override;
	causality::Status reconfigure(const causality::ProbePolicy& policy) override;
	void stop() noexcept override;

private:
	struct Runtime;
	const uint32_t target_pid_;
	const uint64_t map_budget_;
	const std::shared_ptr<ProbePool> pool_;
	std::mutex lifecycle_;
	mutable std::mutex mutex_;
	std::shared_ptr<Runtime> runtime_;
	causality::CapabilitySet inactive_;
};

}  // namespace etrace::agent::linux_source
