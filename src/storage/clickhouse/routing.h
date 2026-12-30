#pragma once
#include <stop_token>
#include "storage/clickhouse/clickhouse.h"

namespace etrace::storage::clickhouse {
void validate_routes(const Options&);
struct RouteSlice {
	std::string tenant, job, cluster_uid;
	uint64_t epoch = 0;
	unsigned buckets = 0;
	int64_t begin_ns = 0, end_ns = 0;
	bool verify_reverse = false;
	void validate() const;
};
void decode_fields(config::Fields&, RouteSlice&);
std::vector<std::string> route_schema(const Options&);
void copy_route(std::stop_token, Store&, const Options&, const RouteSlice&);
}  // namespace etrace::storage::clickhouse
