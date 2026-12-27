#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <stop_token>
#include <string>
#include <string_view>
#include <vector>

#include "causality/v1/diagnosis.pb.h"
#include "causality/v1/events.pb.h"
#include "core/causality/facts.h"

namespace etrace::causality {

enum class StatusCode : uint8_t {
	ok = 0,
	invalid_argument = 1,
	unavailable = 2,
	budget_exhausted = 3,
	conflict = 4,
	internal_error = 5,
};

struct Status {
	StatusCode code = StatusCode::ok;
	std::string message;

	bool ok() const noexcept { return code == StatusCode::ok; }
	static Status Ok() noexcept { return {}; }
	static Status Invalid(std::string msg) { return {StatusCode::invalid_argument, std::move(msg)}; }
	static Status Unavailable(std::string msg) { return {StatusCode::unavailable, std::move(msg)}; }
	static Status BudgetExhausted(std::string msg) { return {StatusCode::budget_exhausted, std::move(msg)}; }
	static Status Conflict(std::string msg) { return {StatusCode::conflict, std::move(msg)}; }
};

struct CapabilitySet {
	std::string provider;
	std::vector<v1::SourceCapability> sources;
};

struct SourceConfig {
	std::string host_id;
	std::string job_id;
	std::string proc_root = "/proc";
	uint32_t max_events_per_second = 5000;
};

struct ProbePolicy {
	uint64_t policy_epoch = 0;
	std::vector<std::string> enabled_sources;
	uint32_t max_events_per_second = 5000;
	uint32_t ttl_seconds = 30;
};

class IEventSink {
public:
	virtual ~IEventSink() = default;
	virtual Status emit(v1::Event event) = 0;
	virtual Status flush(std::stop_token st) = 0;
};

class IEventSource {
public:
	virtual ~IEventSource() = default;
	virtual CapabilitySet capabilities() const = 0;
	virtual Status start(const SourceConfig& cfg, IEventSink& sink) = 0;
	virtual Status reconfigure(const ProbePolicy& policy) = 0;
	virtual void stop() noexcept = 0;
};

// Read-only indexed view over a bounded event window for rule evaluation
// without O(n^2) full-window scans.
class ResourceView {
public:
	virtual ~ResourceView() = default;
	virtual const v1::Event* find_event(const EventKey& id) const = 0;
	virtual std::span<const v1::Event* const> events_for_resource(const ResourceKey& resource) const = 0;
	virtual bool lifecycle_allows(const v1::Event& event, const v1::Identity& resource) const = 0;
	virtual bool collective_binds(const v1::Event& before, const v1::Event& after,
	                              const v1::Identity& resource) const = 0;
};

class IEdgeSink {
public:
	virtual ~IEdgeSink() = default;
	virtual bool accept(v1::DependencyEdge edge) = 0;
};

class ICorrelationRule {
public:
	virtual ~ICorrelationRule() = default;
	virtual std::string_view id() const noexcept = 0;
	virtual v1::Relation relation() const noexcept = 0;
	virtual Status evaluate(const v1::Event& dependent, const v1::Dependency& binding, const ResourceView& view,
	                        IEdgeSink& sink) const = 0;
};

struct GraphSnapshot {
	uint64_t revision = 0;
	v1::WindowInput input;
};

struct SolveRequest {
	std::string tenant;
	std::string job_id;
	v1::EventId target;
};

struct SolveBudget;

class ICausalitySolver {
public:
	virtual ~ICausalitySolver() = default;
	virtual v1::Diagnosis solve(const GraphSnapshot& snapshot, const SolveRequest& req,
	                            const SolveBudget& budget) const = 0;
};

}  // namespace etrace::causality
