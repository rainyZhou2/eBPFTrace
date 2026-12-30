#pragma once

#include <ostream>
#include <string>
#include <vector>

namespace etrace::app::snapshot {
int run(const std::string& name, const std::vector<std::string>& args, std::ostream& out, std::ostream& err);
}
