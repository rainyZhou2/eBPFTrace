#pragma once
#include <cstdint>
#include <functional>
#include <map>
#include <mutex>
#include <string>
#include <string_view>
#include <tuple>
#include <vector>
#include "causality/v1/service.pb.h"

namespace etrace::causality {
class LeaseHttpClient;
}

namespace etrace::coordinator {
class FencedGrantStore;
}

namespace etrace::collector {
class PlanQuota {
public:
	using RackResolver = std::function<std::string(std::string_view)>;

	explicit PlanQuota(uint32_t tenant_limit, causality::LeaseHttpClient* client = nullptr, std::string ns = {});
	void attach_storm_grants(coordinator::FencedGrantStore* grants, std::string cluster_uid = "default",
	                         RackResolver rack_resolver = {});
	uint64_t reserve(std::string_view tenant, std::string_view job, std::string_view host, std::string_view id,
	                 uint32_t hosts, int64_t now_ns, int64_t deadline_ns, int64_t* started = nullptr);
	uint64_t reserve_plan(std::string_view tenant, std::string_view job, std::string_view id,
	                      causality::v1::PlanAssignment& plan, const std::vector<std::string>& eligible,
	                      uint32_t hosts, int64_t now_ns, int64_t& started);
	uint64_t revoke(std::string_view tenant, std::string_view job, std::string_view host,
	                std::string_view capture_ref, int64_t now_ns);
	bool confirm_withdrawn(std::string_view tenant, std::string_view job, std::string_view host, int64_t now_ns);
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
	struct StormBinding {
		std::string plan_hash;
		std::string grant_id;
		uint64_t fence = 0;
		int64_t deadline = 0;
	};
	using StormKey = std::tuple<std::string, std::string, std::string>;

	uint64_t reserve_with_storm_gate(std::string_view tenant, std::string_view job, std::string_view host,
	                                 Slot& slot, uint32_t hosts, int64_t now_ns,
	                                 causality::v1::PlanAssignment* plan, const std::vector<std::string>& eligible);
	uint64_t transact(std::string_view tenant, Slot& slot, uint32_t hosts, int64_t now_ns,
	                  causality::v1::PlanAssignment* plan = nullptr, const std::vector<std::string>& eligible = {});
	uint64_t apply(Budget& budget, Slot& slot, uint32_t hosts, int64_t now_ns) const;
	uint32_t limit_;
	causality::LeaseHttpClient* client_;
	std::string ns_;
	std::mutex mutex_;
	Budget local_;

	std::mutex storm_mu_;
	coordinator::FencedGrantStore* storm_grants_ = nullptr;
	std::string cluster_uid_ = "default";
	RackResolver rack_resolver_;
	std::map<StormKey, StormBinding> storm_bindings_;
};
}  // namespace etrace::collector
