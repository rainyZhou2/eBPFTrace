#include "collector/causality/admission.h"

#include <algorithm>
#include <utility>

#include "core/causality/ingest.h"
#include "platform/config.h"

namespace etrace::collector {

void decode_fields(config::Fields& fields, FactQuota& quota) {
	fields("bytes_per_second", quota.bytes_per_second)("burst_bytes", quota.burst_bytes)(
	        "events_per_second", quota.events_per_second)("burst_events", quota.burst_events);
}

void FactQuota::validate() const {
	auto valid = [](uint64_t rate, uint64_t burst, uint64_t minimum) {
		constexpr auto exact_limit = uint64_t{1} << 53;
		return (!rate && !burst) || (rate && rate <= exact_limit && minimum <= burst && burst <= exact_limit);
	};
	if (!valid(bytes_per_second, burst_bytes, causality::kFactBatchBytes) ||
	    !valid(events_per_second, burst_events, causality::kFactBatchLimit))
		throw Error("fact quota requires a rate and burst covering one maximum batch per enabled dimension");
}

FactAdmission::FactAdmission(FactQuota tenant, FactQuota job, uint32_t job_concurrency)
    : tenant_limit_(tenant), job_limit_(job), concurrency_(job_concurrency) {
	tenant.validate();
	job.validate();
}

bool FactAdmission::Bucket::replenish(Time now, const FactQuota& quota, size_t size, size_t count) {
	now = std::max(updated, now);
	const double elapsed = std::chrono::duration<double>(now - updated).count();
	bytes = std::min<double>(quota.burst_bytes, bytes + elapsed * quota.bytes_per_second);
	events = std::min<double>(quota.burst_events, events + elapsed * quota.events_per_second);
	updated = now;
	return (!quota.bytes_per_second || bytes >= size) && (!quota.events_per_second || events >= count);
}

FactAdmission::Permit::Permit(FactAdmission& owner, Bucket& bucket) : owner_(&owner), bucket_(bucket) {}
FactAdmission::Permit::Permit(Permit&& other) noexcept
    : owner_(std::exchange(other.owner_, nullptr)), bucket_(other.bucket_) {}
FactAdmission::Permit::~Permit() {
	if (owner_) {
		std::lock_guard lock(owner_->mutex_);
		--bucket_.active;
	}
}

std::optional<FactAdmission::Permit> FactAdmission::acquire(const std::string& job, size_t size, size_t count,
                                                            Time now) {
	std::lock_guard lock(mutex_);
	// Only authorized jobs reach this point. Grant cardinality bounds the map.
	auto [it, inserted] = jobs_.try_emplace(job);
	auto& local = it->second;
	if (inserted) {
		local = {now, static_cast<double>(job_limit_.burst_bytes),
		         static_cast<double>(job_limit_.burst_events)};
		if (jobs_.size() == 1)
			tenant_ = {now, static_cast<double>(tenant_limit_.burst_bytes),
			           static_cast<double>(tenant_limit_.burst_events)};
	}
	if ((concurrency_ && local.active >= concurrency_) || !local.replenish(now, job_limit_, size, count) ||
	    !tenant_.replenish(now, tenant_limit_, size, count))
		return {};
	if (job_limit_.bytes_per_second)
		local.bytes -= size;
	if (job_limit_.events_per_second)
		local.events -= count;
	if (tenant_limit_.bytes_per_second)
		tenant_.bytes -= size;
	if (tenant_limit_.events_per_second)
		tenant_.events -= count;
	++local.active;
	return Permit(*this, local);
}

}  // namespace etrace::collector
