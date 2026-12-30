#pragma once
#include <functional>
#include <map>
#include <set>
#include "causality/partition/shard.h"

namespace etrace::causality::partition {
struct Frontier;
inline constexpr auto window_algorithm = "window-sources-v1";
void compress_runs(const v1::WindowInput&, v2::LeafGraph&, const SolveBudget&);
v2::LeafGraph index_leaf(const v1::WindowInput&, size_t shard, size_t segment, const SolveBudget&);
bool covers(const v2::LeafGraph&, const v2::PlanManifest&, size_t index);

class WindowGraph {
public:
	bool append(const v2::LeafGraph&, const SolveBudget&);
	using EvidenceReader = std::function<std::string(const std::string&)>;
	bool expose(const v1::EventId&, const SolveBudget&, const EvidenceReader&, size_t remaining_bytes);
	bool verifies(const v1::WindowInput&, const std::vector<std::string>&, size_t segment) const;
	std::optional<v1::Diagnosis> fold(v1::WindowInput&, const SolveBudget&, Frontier* frontier = nullptr) const;
	std::vector<std::string> select(const std::string& target, const SolveBudget&) const;

private:
	struct Source {
		std::set<std::string> parents, resources;
		std::string producer;
		std::map<uint64_t, std::string> proofs;
		uint64_t rows = 0, bytes = 0, first = UINT64_MAX, last = 0;
		bool required = false;
	};
	std::map<std::string, Source> sources_;
	std::map<std::string, std::set<std::string>> resources_;
	size_t entries_ = 0;
	bool fixed_ = true;
	size_t endpoint_bytes_ = 0;
	std::vector<v2::LeafGraph::Run> runs_;
	std::vector<std::string> evidence_;
};
}  // namespace etrace::causality::partition
