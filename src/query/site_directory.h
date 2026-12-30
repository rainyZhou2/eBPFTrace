#pragma once
#include <map>
#include <string>
#include <vector>
#include "query/auth.h"

namespace httplib {
class Server;
}
namespace etrace::query {
struct SiteRoute {
	std::string job, cluster_uid, query_origin;
	uint64_t routing_epoch = 0;
	void validate() const;
};
void decode_fields(config::Fields&, SiteRoute&);

class SiteDirectory {
public:
	explicit SiteDirectory(const std::vector<SiteRoute>& sites);
	void routes(httplib::Server&, const Auth&) const;

private:
	std::map<std::string, SiteRoute> sites_;
};
}  // namespace etrace::query
