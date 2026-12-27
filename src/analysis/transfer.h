#pragma once

#include "causality/window.h"

namespace etrace::causality {

std::vector<v1::Dependency> transfer_dependencies(const Window& window, const v1::Event& event,
                                                  std::set<std::string>& reasons);
bool transfer_binding(const ResourceView& view, const v1::Event& from, const v1::Event& to,
                      const v1::Identity& resource);

}  // namespace etrace::causality
