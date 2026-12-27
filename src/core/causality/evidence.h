#pragma once

#include "causality/v1/events.pb.h"

namespace etrace::causality {

const v1::Identity* transfer_token(const v1::Event& event);
bool valid_topology(const v1::Event& event);
bool valid_storage_io(const v1::Event& event);
bool valid_transfer(const v1::Event& event);
bool valid_workload(const v1::Event& event);
bool valid_membership_chunk(const v1::GroupMembership& chunk);
}  // namespace etrace::causality
