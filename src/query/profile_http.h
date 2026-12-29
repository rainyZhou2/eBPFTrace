#pragma once

#include "storage/evidence.h"

namespace httplib {
struct Response;
}

namespace etrace::query {
void send_wait_profile(httplib::Response& res, const storage::EvidenceLookup& result, std::string origin);
}  // namespace etrace::query
