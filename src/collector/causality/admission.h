#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <map>
#include <mutex>
#include <optional>
#include <string>

namespace etrace::config {
class Fields;
}

namespace etrace::collector {

struct FactQuota {
	uint64_t bytes_per_second = 0;
	uint64_t burst_bytes = 0;
	uint64_t events_per_second = 0;
	uint64_t burst_events = 0;
	void validate() const;
};

void decode_fields(config::Fields& fields, FactQuota& quota);

class FactAdmission {
	using Time = std::chrono::steady_clock::time_point;

	struct Bucket {
		Time updated;
		double bytes = 0, events = 0;
		uint32_t active = 0;
		bool replenish(Time now, const FactQuota& quota, size_t size, size_t count);
	};

public:
	class Permit {
	public:
		Permit(const Permit&) = delete;
		Permit& operator=(const Permit&) = delete;
		Permit(Permit&& other) noexcept;
		Permit& operator=(Permit&&) = delete;
		~Permit();

	private:
		friend class FactAdmission;
		Permit(FactAdmission& owner, Bucket& bucket);
		FactAdmission* owner_;
		Bucket& bucket_;
	};

	FactAdmission(FactQuota tenant, FactQuota job, uint32_t job_concurrency);
	[[nodiscard]] std::optional<Permit> acquire(const std::string& job, size_t size, size_t count,
	                                            Time now = std::chrono::steady_clock::now());

private:
	std::mutex mutex_;
	FactQuota tenant_limit_, job_limit_;
	uint32_t concurrency_;
	Bucket tenant_;
	std::map<std::string, Bucket> jobs_;
};

}  // namespace etrace::collector
