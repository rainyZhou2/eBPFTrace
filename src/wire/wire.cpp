#include "wire/wire.h"
#include "model/offcpu_evidence.h"

#include <algorithm>
#include <format>
#include <string_view>

namespace etrace::wire {

namespace pb = etrace::v1;

namespace {

bool exceeds(size_t value, size_t limit) {
	return limit > 0 && value > limit;
}

void check_string(std::string_view value, const Limits& limits, std::string_view field) {
	if (exceeds(value.size(), limits.max_string_bytes)) {
		throw InvalidBatch(std::format("{} exceeds {} bytes", field, limits.max_string_bytes));
	}
}

void task_to_proto(const model::Task& t, pb::Task* out) {
	out->set_pid(t.pid);
	out->set_tid(t.tid);
	out->set_comm(t.comm);
	out->set_container_id(t.container_id);
	if (!t.pod.empty()) {
		auto* p = out->mutable_pod();
		p->set_uid(t.pod.uid);
		p->set_name(t.pod.name);
		p->set_namespace_(t.pod.ns);
		p->set_container(t.pod.container);
	}
}

void set_task(const model::Task& t, auto* msg) {
	if (!t.empty()) {
		task_to_proto(t, msg->mutable_task());
	}
}

model::Task task_from_proto(const pb::Task& t, const Limits& limits) {
	check_string(t.comm(), limits, "task comm");
	check_string(t.container_id(), limits, "container id");
	const auto& p = t.pod();
	check_string(p.uid(), limits, "pod uid");
	check_string(p.name(), limits, "pod name");
	check_string(p.namespace_(), limits, "pod namespace");
	check_string(p.container(), limits, "pod container");
	return model::Task{t.pid(), t.tid(), t.comm(), t.container_id(),
	                   model::PodRef{p.uid(), p.name(), p.namespace_(), p.container()}};
}

void stack_to_proto(const model::Stack& s, pb::Stack* out) {
	out->mutable_frames()->Reserve(static_cast<int>(s.size()));
	for (const auto& f : s) {
		auto* pf = out->add_frames();
		pf->set_address(f.address);
		pf->set_function(f.function);
		pf->set_module(f.module);
		pf->set_kind(static_cast<pb::FrameKind>(f.kind));
	}
}

model::Stack stack_from_proto(const pb::Stack& s, const Limits& limits) {
	if (exceeds(static_cast<size_t>(s.frames_size()), limits.max_frames)) {
		throw InvalidBatch(std::format("stack has more than {} frames", limits.max_frames));
	}
	model::Stack out;
	out.reserve(static_cast<size_t>(s.frames_size()));
	for (const auto& f : s.frames()) {
		check_string(f.function(), limits, "frame function");
		check_string(f.module(), limits, "frame module");
		out.push_back(
		        model::Frame{f.address(), f.function(), f.module(), static_cast<model::FrameKind>(f.kind())});
	}
	return out;
}

void trace_to_proto(const model::TraceContext& t, pb::TraceContext* out) {
	out->set_trace_id(t.trace_id.data(), t.trace_id.size());
	out->set_span_id(t.span_id.data(), t.span_id.size());
}

model::TraceContext trace_from_proto(const pb::TraceContext& t) {
	model::TraceContext out;
	if (t.trace_id().empty()) {
		return out;
	}
	if (t.trace_id().size() != 16 || (!t.span_id().empty() && t.span_id().size() != 8)) {
		throw InvalidBatch("trace context has invalid length");
	}
	std::copy(t.trace_id().begin(), t.trace_id().end(), out.trace_id.begin());
	std::copy(t.span_id().begin(), t.span_id().end(), out.span_id.begin());
	return out;
}

pb::Evidence evidence_to_proto(model::Evidence e) {
	switch (e) {
		case model::Evidence::observed:
			return pb::EVIDENCE_OBSERVED;
		case model::Evidence::inferred:
			return pb::EVIDENCE_INFERRED;
		default:
			return pb::EVIDENCE_UNSPECIFIED;
	}
}

model::Evidence evidence_from_proto(pb::Evidence e) {
	switch (e) {
		case pb::EVIDENCE_OBSERVED:
			return model::Evidence::observed;
		case pb::EVIDENCE_INFERRED:
			return model::Evidence::inferred;
		default:
			return model::Evidence::unknown;
	}
}

template <class Msg>
void chain_to_proto(const std::vector<model::Hop>& c, Msg* out) {
	for (const auto& h : c) {
		auto* ph = out->add_chain();
		set_task(h.task, ph);
		if (!h.wake_stack.empty()) {
			stack_to_proto(h.wake_stack, ph->mutable_wake_stack());
		}
		if (!h.wait_stack.empty()) {
			stack_to_proto(h.wait_stack, ph->mutable_wait_stack());
		}
		ph->set_wait_ns(h.wait_ns);
		if (h.trace.valid()) {
			trace_to_proto(h.trace, ph->mutable_trace());
		}
		ph->set_wake_evidence(evidence_to_proto(h.wake_evidence));
		ph->set_wait_evidence(evidence_to_proto(h.wait_evidence));
	}
}

template <class Msg>
std::vector<model::Hop> chain_from_proto(const Msg& m, const Limits& limits) {
	if (exceeds(static_cast<size_t>(m.chain_size()), limits.max_hops)) {
		throw InvalidBatch(std::format("chain has more than {} hops", limits.max_hops));
	}
	std::vector<model::Hop> out;
	out.reserve(static_cast<size_t>(m.chain_size()));
	for (const auto& h : m.chain()) {
		model::Hop hop{task_from_proto(h.task(), limits), stack_from_proto(h.wake_stack(), limits),
		               stack_from_proto(h.wait_stack(), limits), h.wait_ns(), trace_from_proto(h.trace())};
		hop.wake_evidence = evidence_from_proto(h.wake_evidence());
		hop.wait_evidence = evidence_from_proto(h.wait_evidence());
		out.push_back(std::move(hop));
	}
	return out;
}

}  // namespace

void to_proto(const model::Batch& b, pb::Batch& out) {
	out.set_id(b.id);
	out.set_evidence_job(b.evidence_job);
	out.set_original_batch_id(b.original_batch_id);
	out.set_event_offset(b.event_offset);
	auto* r = out.mutable_resource();
	r->set_node(b.resource.node);
	r->set_agent_id(b.resource.agent_id);
	r->set_agent_version(b.resource.agent_version);
	for (const auto& [k, v] : b.resource.labels) {
		(*r->mutable_labels())[k] = v;
	}
	out.set_window_start_unix_nano(unix_nano(b.window_start));
	out.set_window_end_unix_nano(unix_nano(b.window_end));
	out.mutable_offcpu()->Reserve(static_cast<int>(b.offcpu.size()));
	for (const auto& s : b.offcpu) {
		auto* ps = out.add_offcpu();
		set_task(s.task, ps);
		if (!s.stack.empty()) {
			stack_to_proto(s.stack, ps->mutable_stack());
		}
		chain_to_proto(s.chain, ps);
		ps->set_blocked_ns(s.blocked_ns);
		ps->set_count(s.count);
		ps->set_reason(static_cast<pb::OffCPUReason>(s.reason));
	}
	out.mutable_events()->Reserve(static_cast<int>(b.events.size()));
	for (const auto& e : b.events) {
		auto* pe = out.add_events();
		set_task(e.task, pe);
		if (!e.stack.empty()) {
			stack_to_proto(e.stack, pe->mutable_stack());
		}
		chain_to_proto(e.chain, pe);
		pe->set_start_unix_nano(unix_nano(e.start));
		pe->set_end_unix_nano(unix_nano(e.end));
		pe->set_reason(static_cast<pb::OffCPUReason>(e.reason));
		if (e.trace.valid()) {
			trace_to_proto(e.trace, pe->mutable_trace());
		}
		pe->set_evidence_id(e.evidence_id);
		pe->set_gpu_stream(e.gpu.stream);
		pe->set_gpu_launches(e.gpu.launches);
	}
}

model::Batch from_proto(const pb::Batch& p, const Limits& limits) {
	if (p.id().empty()) {
		throw InvalidBatch("batch id is required");
	}
	check_string(p.id(), limits, "batch id");
	if (p.resource().node().empty()) {
		throw InvalidBatch("batch resource node is required");
	}
	if (p.window_end_unix_nano() < p.window_start_unix_nano()) {
		throw InvalidBatch("batch window end precedes start");
	}
	if (exceeds(static_cast<size_t>(p.offcpu_size()), limits.max_samples)) {
		throw InvalidBatch(std::format("batch has more than {} samples", limits.max_samples));
	}
	if (exceeds(static_cast<size_t>(p.events_size()), limits.max_events)) {
		throw InvalidBatch(std::format("batch has more than {} events", limits.max_events));
	}
	const auto& r = p.resource();
	check_string(r.node(), limits, "resource node");
	check_string(r.agent_id(), limits, "agent id");
	check_string(r.agent_version(), limits, "agent version");
	if (exceeds(r.labels_size(), limits.max_labels)) {
		throw InvalidBatch(std::format("resource has more than {} labels", limits.max_labels));
	}
	model::Batch b;
	b.id = p.id();
	if (p.evidence_job().size() > 128 || (!p.evidence_job().empty() && r.labels().contains("job_attempt")))
		throw InvalidBatch("invalid evidence job scope");
	b.evidence_job = p.evidence_job();
	const bool scoped = !b.evidence_job.empty() || r.labels().contains("job_attempt");
	if (scoped && (p.id().size() > 512 || r.agent_id().size() > 256 || r.node().size() > 256))
		throw InvalidBatch("oversized evidence identity");
	if (p.original_batch_id().empty()) {
		if (p.event_offset())
			throw InvalidBatch("missing original batch");
	} else {
		const auto prefix = p.original_batch_id() + "/";
		if (!scoped || !p.id().starts_with(prefix) || p.id().size() <= prefix.size() ||
		    p.id().find_first_not_of("0123456789", prefix.size()) != std::string::npos ||
		    p.event_offset() > UINT32_MAX - static_cast<uint32_t>(p.events_size()))
			throw InvalidBatch("invalid evidence batch partition");
		b.original_batch_id = p.original_batch_id();
		b.event_offset = p.event_offset();
	}
	b.resource.node = r.node();
	b.resource.agent_id = r.agent_id();
	b.resource.agent_version = r.agent_version();
	for (const auto& [k, v] : r.labels()) {
		check_string(k, limits, "label key");
		check_string(v, limits, "label value");
		b.resource.labels[k] = v;
	}
	b.window_start = from_unix_nano(p.window_start_unix_nano());
	b.window_end = from_unix_nano(p.window_end_unix_nano());
	b.offcpu.reserve(static_cast<size_t>(p.offcpu_size()));
	for (const auto& s : p.offcpu()) {
		b.offcpu.push_back(model::OffCPUSample{task_from_proto(s.task(), limits),
		                                       stack_from_proto(s.stack(), limits), chain_from_proto(s, limits),
		                                       s.blocked_ns(), s.count(),
		                                       static_cast<model::OffCPUReason>(s.reason())});
	}
	b.events.reserve(static_cast<size_t>(p.events_size()));
	for (const auto& e : p.events()) {
		if (e.end_unix_nano() < e.start_unix_nano()) {
			throw InvalidBatch("event end precedes start");
		}
		b.events.push_back(model::OffCPUEvent{
		        task_from_proto(e.task(), limits), stack_from_proto(e.stack(), limits),
		        chain_from_proto(e, limits), from_unix_nano(e.start_unix_nano()),
		        from_unix_nano(e.end_unix_nano()), static_cast<model::OffCPUReason>(e.reason()),
		        trace_from_proto(e.trace()), model::GPUWait{e.gpu_stream(), e.gpu_launches()}});
		if (!e.evidence_id().empty()) {
			if (b.evidence_job.empty() || e.evidence_id().size() != 64 ||
			    e.evidence_id() != model::offcpu_evidence_id(b, b.evidence_job, b.events.size() - 1))
				throw InvalidBatch("invalid offcpu evidence identity");
			b.events.back().evidence_id = e.evidence_id();
		}
	}
	return b;
}

}  // namespace etrace::wire
