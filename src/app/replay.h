#pragma once
#include <iosfwd>
#include <string>
#include <vector>
namespace etrace::app::causality_cli {
int replay(const std::vector<std::string>& args, std::ostream& out, std::ostream& err);

}  // namespace etrace::app::causality_cli
