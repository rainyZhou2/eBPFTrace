#pragma once

#include "query/auth.h"
#include "storage/causality.h"

namespace etrace::query {
struct ImpactPage {
	struct Match {
		std::string job, diagnosis, snapshot;
		causality::v1::ImpactTarget target;
	};
	std::string status, next_cursor;
	causality::v1::ImpactRequest request;
	std::vector<std::string> boundaries, topology;
	std::vector<Match> targets;
};

enum class ImpactError { invalid, denied, missing, cursor };

class ImpactService {
public:
	ImpactService(causality::Repository& repo, std::string tenant);
	std::string submit(causality::v1::ImpactRequest request, const AccessScope* access,
	                   std::string_view principal) const;
	ImpactPage read(const std::string& id, const AccessScope* access, std::string_view principal,
	                const std::string& cursor) const;

private:
	causality::Repository& repo_;
	std::string tenant_;
};
}  // namespace etrace::query
