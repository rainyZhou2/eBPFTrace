#pragma once

#include <cstddef>
#include <vector>

namespace etrace::causality::partition {

using Adjacency = std::vector<std::vector<size_t>>;

Adjacency cycles(const Adjacency& graph, size_t shards);

}  // namespace etrace::causality::partition
