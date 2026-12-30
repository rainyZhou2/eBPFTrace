#include "toolkit/window_budget.h"

#include <google/protobuf/message.h>

namespace etrace::toolkit {
namespace proto = google::protobuf;

void WindowBudget::reset() {
	remaining_ = {};
}

bool WindowBudget::admit(const proto::Message& message) {
	auto next = remaining_;
	if (!next.fields)
		return false;
	--next.fields;
	if (!consume(message, 0, next))
		return false;
	remaining_ = next;
	return true;
}

bool WindowBudget::consume(const proto::Message& message, std::size_t depth, Remaining& budget) {
	if (depth >= scratch_.size() || !budget.messages)
		return false;
	--budget.messages;
	const auto* reflection = message.GetReflection();
	const auto unknown = static_cast<std::size_t>(reflection->GetUnknownFields(message).field_count());
	if (unknown > budget.fields)
		return false;
	budget.fields -= unknown;
	auto& fields = scratch_[depth];
	reflection->ListFields(message, &fields);
	for (const auto* field : fields) {
		const bool repeated = field->is_repeated();
		const auto count = repeated ? reflection->FieldSize(message, field) : 1;
		// Packed primitive arrays have a single wire tag, matching the reader's preflight.
		const auto tags = static_cast<std::size_t>(field->is_packed() ? 1 : count);
		if (tags > budget.fields)
			return false;
		budget.fields -= tags;
		if (field->cpp_type() != proto::FieldDescriptor::CPPTYPE_MESSAGE)
			continue;
		for (int i = 0; i < count; ++i) {
			const auto& child = repeated ? reflection->GetRepeatedMessage(message, field, i)
			                             : reflection->GetMessage(message, field);
			if (!consume(child, depth + 1, budget))
				return false;
		}
	}
	return true;
}
}  // namespace etrace::toolkit
