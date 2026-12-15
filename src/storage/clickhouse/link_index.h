#pragma once
#include <string>
#include "causality/v1/events.pb.h"
namespace etrace::storage::clickhouse {
std::string index_keys(const causality::v1::Event& event);
}
