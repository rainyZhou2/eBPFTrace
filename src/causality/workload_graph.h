#pragma once
#include "causality/solved.h"

namespace etrace::causality::detail {
class WorkloadIndex {
public:
	explicit WorkloadIndex(const Window& window);
	NodeBindings resolve(const v1::Event& event, size_t remaining);

private:
	using Text = std::string_view;
	using TrainingRun = std::tuple<Text, Text, Text, uint64_t, uint64_t>;
	using Step = std::tuple<TrainingRun, uint64_t, uint64_t>;
	using Participant = std::tuple<TrainingRun, uint64_t, uint32_t>;
	using Batch =
	        std::tuple<std::string_view, std::string_view, std::string_view, uint64_t, std::string_view, uint64_t>;
	using Operation = std::tuple<Text, Text, Text, uint64_t, uint64_t, Text>;
	using CacheKey = std::tuple<Text, Text, Text, Text, uint64_t, Text, Text, uint64_t, Text, Text, Text, Text,
	                            Text, Text, uint32_t, uint64_t>;
	using Remote = std::tuple<CacheKey, Text, Text>;
	static CacheKey cache_key(const v1::Event& event);
	static Remote transfer_key(const v1::Event& event);
	static TrainingRun training_run(const v1::WorkloadPhase& w);
	static Step step_key(const v1::WorkloadPhase& w);
	const v1::Event* operation(const v1::WorkloadPhase& w, Text id) const;
	bool unique_contribution(const v1::Event& parent, const v1::Event& owner) const;
	bool verified_schedule(const v1::Event& owner) const;
	const v1::Event* verified_dispatch(const v1::Event& owner) const;
	NodeBindings cache_branch(const v1::Event& event) const;
	bool bind_operations(const v1::Event& owner, const v1::Event& target, NodeBindings& output) const;
	std::map<Operation, const v1::Event*> operations_;
	std::map<Remote, const v1::Event*> sends_;
	std::map<CacheKey, std::map<Text, const v1::Event*>> cache_;
	size_t remaining_checks_;
	const Window& window_;
	std::map<Step, std::vector<const v1::Event*>> steps_;
	std::map<std::tuple<Step, uint32_t, Text>, size_t> pipeline_producers_;
	std::map<std::tuple<Step, uint32_t, uint32_t>, size_t> routes_;
	std::map<Participant, const v1::Event*> schedules_;
	std::map<std::tuple<Step, uint32_t, uint32_t>, const v1::Event*> dispatches_;
	std::map<Participant, size_t> joins_;
	std::map<std::tuple<TrainingRun, uint32_t, Text>, size_t> writes_;
	std::map<Batch, const v1::Event*> batches_;
};
}  // namespace etrace::causality::detail
