#include "model/resource_attributes.h"

namespace etrace::model {

bool ResourceAttributes::record(const std::string& name, const std::string& value) {
	if (name == "service.name" || name == "service.namespace" || name == "service.instance.id" ||
	    name == "service.version" || name == "host.name" || name == "k8s.pod.uid" || name == "k8s.namespace.name" ||
	    name == "k8s.pod.name" || name == "k8s.container.name" || name == "container.id" ||
	    name == "etrace.provider" || name == "etrace.conversion.version" || name == "etrace.evidence.kind") {
		const auto [entry, inserted] = values_.emplace("resource." + name, value);
		return inserted || entry->second == value;
	}
	return true;
}

void ResourceAttributes::attach(std::string& service, std::map<std::string, std::string>& attributes) const {
	if (auto name = values_.find("resource.service.name"); name != values_.end())
		service = name->second;
	for (const auto& [k, v] : values_)
		attributes.insert_or_assign(k, v);
}

}  // namespace etrace::model
