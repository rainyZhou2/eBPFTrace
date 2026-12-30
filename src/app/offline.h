#pragma once
#include <ostream>
#include <string>
#include <vector>

namespace etrace::app::offline {
int run(const std::string& name, const std::vector<std::string>& args, std::ostream& out, std::ostream& err);
}
