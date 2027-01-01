#pragma once

#include <nlohmann/json.hpp>
#include "causality/engine.h"
#include "recorder/archive.h"

namespace etrace::report {
using Json = nlohmann::json;
class WitnessOutput {
public:
	WitnessOutput(const causality::v1::WindowInput&, const causality::v1::Diagnosis&,
	              const causality::SolveBudget&);
	[[nodiscard]] bool append(Json& array, Json row);
	size_t remaining() const noexcept { return std::min(remaining_, section_); }
	size_t used() const noexcept { return used_; }
	void next_section() noexcept { section_ = section_limit_; }

private:
	size_t used_, remaining_, section_limit_, section_;
};
Json project(const causality::v1::WindowInput& window, const causality::v1::Diagnosis& diagnosis,
             std::string_view encoded, bool impact, const causality::SolveBudget& budget = {});
Json attribution(const causality::v1::WindowInput&, const causality::v1::Diagnosis&, const causality::SolveBudget&);
Json attribution(const causality::v1::WindowInput&, const causality::v1::Diagnosis&, const causality::SolveBudget&,
                 WitnessOutput&);
void explain(Json&, const causality::v1::WindowInput&, const causality::v1::Diagnosis&, const causality::SolveBudget&);
void explain(Json&, const causality::v1::WindowInput&, const causality::v1::Diagnosis&, const causality::SolveBudget&,
             WitnessOutput&);
void attach_profiles(Json& result, const recorder::ArchiveReader& reader, const causality::SolveBudget& budget);
Json audit_claim_requirements(const causality::v1::WindowInput& window, const causality::v1::Diagnosis& diagnosis);
std::string offline_html(const Json& result);
}  // namespace etrace::report
