#pragma once

#include <ostream>
#include <string>
#include <vector>

namespace etrace::app::local_agent {
int run(const std::vector<std::string>& args, std::ostream& out, std::ostream& err);
}
