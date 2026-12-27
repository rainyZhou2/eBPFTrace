#pragma once

#include "causality/solved.h"

namespace etrace::causality::detail {

class CollectiveGraph {
public:
	CollectiveGraph(const Window& window, const SolveBudget& budget, Solved& result,
	                std::set<const v1::Event*>& reached, std::set<EventKey>& evidence,
	                std::set<std::string>& reasons);
	bool discover(size_t output);
	void link();
	void annotate();
	size_t remaining_edges() const;

private:
	using GateKey = std::pair<Collectives::Key, std::optional<uint32_t>>;
	struct Gate {
		size_t index = 0;
		std::vector<size_t> inputs;
		std::vector<size_t> outputs;
		std::map<std::tuple<std::string_view, std::string_view, uint64_t>, uint64_t> latest_raw;
	};
	const Window& window_;
	const SolveBudget& budget_;
	Solved& result_;
	std::set<const v1::Event*>& reached_;
	std::set<EventKey>& evidence_;
	std::set<std::string>& reasons_;
	std::map<GateKey, Gate> gates_;
	size_t scans_ = 0;

	bool build(const GateKey& key, Gate& gate, const Collectives::Group& group, const v1::Event& event);
};

v1::NodeRef node_ref(const Solved& result, size_t position);

}  // namespace etrace::causality::detail
