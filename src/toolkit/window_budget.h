#pragma once

#include <array>
#include <vector>

#include "platform/protobuf_limits.h"

namespace google::protobuf {
class Message;
class FieldDescriptor;
}  // namespace google::protobuf

namespace etrace::toolkit {
class WindowBudget {
public:
	// Account for a length-delimited field atomically, including its descendants.
	[[nodiscard]] bool admit(const google::protobuf::Message& message);
	void reset();

private:
	struct Remaining {
		// Reserve the enclosing window, its snapshot manifest and scalar fields set at seal time.
		std::size_t messages = protobuf_limits::messages - 2;
		std::size_t fields = protobuf_limits::fields - 32;
	};
	Remaining remaining_;
	std::array<std::vector<const google::protobuf::FieldDescriptor*>, protobuf_limits::depth> scratch_;
	bool consume(const google::protobuf::Message& message, std::size_t depth, Remaining& budget);
};
}  // namespace etrace::toolkit
