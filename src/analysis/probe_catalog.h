#pragma once

#include <map>
#include <set>
#include <string_view>
#include <vector>

#include "causality/v1/events.pb.h"

namespace etrace::causality::probe_catalog {
using Catalog = std::map<std::string_view, const v1::SourceCapability*>;
using Choices = Catalog;

bool closure(const Catalog& catalog, const v1::SourceCapability& source, Choices& choices,
             std::set<std::string_view>& visiting, std::vector<const v1::SourceCapability*>& order);
bool resolves(const v1::SourceCapability& source, std::string_view gap);
bool compatible(const Choices& selected);
}  // namespace etrace::causality::probe_catalog
