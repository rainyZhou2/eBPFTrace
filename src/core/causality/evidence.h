#pragma once

#include <string_view>
#include "causality/v1/events.pb.h"

namespace etrace::causality {

const v1::Identity* transfer_token(const v1::Event& event);
bool valid_progress_service(const v1::Event& event, std::string_view host);
bool valid_topology(const v1::Event& event);
bool valid_storage_io(const v1::Event& event);
bool valid_transfer(const v1::Event& event);
bool valid_workload(const v1::Event& event);
bool valid_membership_chunk(const v1::GroupMembership& chunk);
}  // namespace etrace::causality
