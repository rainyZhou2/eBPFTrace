#pragma once

#include <memory>

#include "platform/config.h"
#include "storage/storage.h"

namespace etrace::storage {

void verify_causality_schema(const config::Plugin& cfg);
bool supports_causality(const config::Plugin& cfg);
std::unique_ptr<Store> open(const config::Plugin& cfg);

}  // namespace etrace::storage
