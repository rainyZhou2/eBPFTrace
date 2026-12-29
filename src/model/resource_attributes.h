#pragma once

#include <map>
#include <string>

namespace etrace::model {

class ResourceAttributes {
public:
	[[nodiscard]] bool record(const std::string& name, const std::string& value);
	void attach(std::string& service, std::map<std::string, std::string>& attributes) const;

private:
	std::map<std::string, std::string> values_;
};

}  // namespace etrace::model
