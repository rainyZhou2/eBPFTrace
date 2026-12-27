#pragma once

#include "causality/window.h"

namespace etrace::causality {

std::vector<v1::Dependency> storage_dependencies(const Window& window, const v1::Event& event,
                                                 std::set<std::string>& reasons);
bool equivalent_ack(const Window& window, const v1::Event& ack, const v1::Event& commit);
bool storage_binding(const ResourceView& view, const v1::Event& prerequisite, const v1::Event& dependent,
                     const v1::Identity& resource);

}  // namespace etrace::causality
