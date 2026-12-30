#pragma once

#include <map>
#include <mutex>
#include <string>

#include "agent/policy/session_budget.h"

namespace etrace::agent::policy {

class NodeBudget {
public:
	explicit NodeBudget(SessionResources limit, SessionResources reserved = {});
	[[nodiscard]] uint64_t acquire(const std::string& owner, SessionResources exclusive, std::string shared_id = {},
	                               SessionResources shared = {});
	[[nodiscard]] bool release(const std::string& owner, uint64_t generation);
	void observe(SessionResources measured);
	SessionResources committed() const;

private:
	struct Allocation {
		uint64_t generation;
		SessionResources exclusive;
		std::string shared_id;
		SessionResources shared;
	};
	SessionResources total(const Allocation* extra = nullptr) const;
	mutable std::mutex mutex_;
	SessionResources limit_, reserved_, measured_;
	std::map<std::string, Allocation> owners_;
	uint64_t generation_ = 0;
};

}  // namespace etrace::agent::policy
