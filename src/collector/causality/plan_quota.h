#pragma once
#include <cstdint>
#include <mutex>
#include <string>
#include <string_view>
#include <vector>
#include "causality/v1/service.pb.h"

namespace etrace::causality {
class LeaseHttpClient;
}

namespace etrace::collector {
class PlanQuota {
public:
	explicit PlanQuota(uint32_t tenant_limit, causality::LeaseHttpClient* client = nullptr, std::string ns = {});
	uint64_t reserve(std::string_view tenant, std::string_view job, std::string_view host, std::string_view id,
	                 uint32_t hosts, int64_t now_ns, int64_t deadline_ns, int64_t* started = nullptr);
	uint64_t reserve_plan(std::string_view tenant, std::string_view job, std::string_view id,
	                      causality::v1::PlanAssignment& plan, const std::vector<std::string>& eligible,
	                      uint32_t hosts, int64_t now_ns, int64_t& started);
	uint64_t revoke(std::string_view tenant, std::string_view job, std::string_view host,
	                std::string_view capture_ref, int64_t now_ns);
	static bool schedule(causality::v1::PlanAssignment& plan, const std::vector<std::string>& eligible,
	                     uint32_t hosts, int64_t now_ns);

private:
	struct Slot {
		std::string job, host, id;
		int64_t deadline;
		uint64_t fence;
		int64_t started = 0;
		bool revoked = false;
	};
	struct Budget {
		uint64_t next = 0;
		std::vector<Slot> slots;
		struct Grant {
			std::string job, host;
			int64_t started;
		};
		std::vector<Grant> history;
	};
	uint64_t transact(std::string_view tenant, Slot& slot, uint32_t hosts, int64_t now_ns,
	                  causality::v1::PlanAssignment* plan = nullptr, const std::vector<std::string>& eligible = {});
	uint64_t apply(Budget& budget, Slot& slot, uint32_t hosts, int64_t now_ns) const;
	uint32_t limit_;
	causality::LeaseHttpClient* client_;
	std::string ns_;
	std::mutex mutex_;
	Budget local_;
};
}  // namespace etrace::collector
