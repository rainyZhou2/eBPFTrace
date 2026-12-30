#include "symbol/debuginfod.h"

namespace etrace::symbol {
void DebuginfodConfig::validate() const {
	if (!urls.empty())
		throw Error("debuginfod is unavailable in the local tool");
}
}  // namespace etrace::symbol
