#pragma once

#include <nlohmann/json.hpp>
#include "causality/engine.h"
#include "recorder/archive.h"

namespace etrace::report {
using Json = nlohmann::json;
Json project(const causality::v1::WindowInput& window, const causality::v1::Diagnosis& diagnosis,
             std::string_view encoded, bool impact, const causality::SolveBudget& budget = {});
Json attribution(const causality::v1::WindowInput&, const causality::v1::Diagnosis&, const causality::SolveBudget&);
void explain(Json&, const causality::v1::WindowInput&, const causality::v1::Diagnosis&, const causality::SolveBudget&);
void attach_profiles(Json& result, const recorder::ArchiveReader& reader, const causality::SolveBudget& budget);
std::string offline_html(const Json& result);
}  // namespace etrace::report
