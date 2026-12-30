#pragma once

#include <ostream>
#include <string>
#include <vector>

namespace etrace::app::record {
int run(const std::vector<std::string>& args, std::ostream& out, std::ostream& err);
}
