#pragma once
#include <cstdint>
#include <mutex>
#include <string>
#include <string_view>
#include <vector>

namespace etrace::causality {
class LeaseHttpClient;
}

namespace etrace::collector {
class PlanQuota {
public:
	explicit PlanQuota(uint32_t tenant_limit, causality::LeaseHttpClient* client = nullptr, std::string ns = {});
	uint64_t reserve(std::string_view tenant, std::string_view job, std::string_view host, std::string_view id,
	                 uint32_t hosts, int64_t now_ns, int64_t deadline_ns);

private:
	struct Slot {
		std::string job, host, id;
		int64_t deadline;
		uint64_t fence;
	};
	struct Budget {
		uint64_t next = 0;
		std::vector<Slot> slots;
	};
	uint64_t apply(Budget& budget, Slot& slot, uint32_t hosts, int64_t now_ns) const;
	uint32_t limit_;
	causality::LeaseHttpClient* client_;
	std::string ns_;
	std::mutex mutex_;
	Budget local_;
};
}  // namespace etrace::collector
