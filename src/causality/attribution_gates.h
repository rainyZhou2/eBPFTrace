#pragma once

#include <map>
#include <string>

#include "causality/attribution_path.h"
#include "core/causality/facts.h"

namespace etrace::causality::detail {
class AttributionGates {
public:
	AttributionGates(const v1::WindowInput&, const v1::Diagnosis&, const SolveBudget&);
	const std::string& limit_reason() const { return limit_reason_; }
	const std::vector<size_t>& incoming(EventKey event) const;
	std::optional<GateWitness> verify(size_t output, std::optional<EventKey> input) const;

private:
	struct Gate {
		std::optional<size_t> node;
		std::map<EventKey, size_t> inputs;
		bool ambiguous = false;
	};
	const v1::Diagnosis& diagnosis_;
	std::string limit_reason_;
	std::map<std::string_view, Gate> gates_;
	std::map<EventKey, std::vector<size_t>> incoming_;
};
}  // namespace etrace::causality::detail
