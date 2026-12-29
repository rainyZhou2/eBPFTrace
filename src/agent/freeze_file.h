#pragma once

#include <string>

namespace etrace::agent {
enum class FreezeState { active, frozen, unavailable };
std::string freeze_path(const std::string& spool_dir);
FreezeState freeze_state(const std::string& path);
bool persist_freeze(const std::string& spool_dir, bool frozen);
}  // namespace etrace::agent
