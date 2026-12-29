#include "query/service.h"

#include <algorithm>
#include <array>
#include <unordered_map>
#include <unordered_set>
#include "platform/hex.h"

namespace etrace::query {

std::vector<std::string> chain_path(const storage::ChainValue& v) {
	std::vector<std::string> path;
	path.reserve(1 + v.stack.size() + v.chain.size() * 4);
	path.push_back(v.comm);
	path.insert(path.end(), v.stack.rbegin(), v.stack.rend());
	for (const auto& h : v.chain) {
		path.emplace_back(kWakeSeparator);
		path.push_back(std::string(kHopPrefix) + h.comm);
		path.insert(path.end(), h.wake_stack.begin(), h.wake_stack.end());
		if (!h.wait_stack.empty()) {
			path.push_back(std::string(kWaitPrefix) + h.comm);
			path.insert(path.end(), h.wait_stack.begin(), h.wait_stack.end());
		}
	}
	return path;
}

std::vector<flame::Line> Service::lines(const FlameRequest& req) {
	auto vals = reader_.offcpu_chains(storage::ChainQuery{req.filter, req.depth, req.limit});
	std::vector<flame::Line> out;
	out.reserve(vals.size());
	for (const auto& v : vals) {
		out.push_back(flame::Line{chain_path(v), v.total_ns});
	}
	return out;
}

std::unique_ptr<flame::Node> Service::tree(const FlameRequest& req) {
	auto root = flame::Node::root();
	for (const auto& l : lines(req)) {
		root->add(l.path, l.value);
	}
	root->sort();
	return root;
}

pprof::Profile Service::profile(const FlameRequest& req) {
	auto vals = reader_.offcpu_chains(storage::ChainQuery{req.filter, req.depth, req.limit});
	return offcpu_profile(vals, req.filter.from, req.filter.to);
}

pprof::Profile offcpu_profile(const std::vector<storage::ChainValue>& vals, Time from, Time to,
                              const std::string& sample_type) {
	pprof::Profile p;
	p.sample_types = {{sample_type, "nanoseconds"}, {"waits", "count"}};
	p.period_type = {sample_type, "nanoseconds"};
	p.period = 1;
	p.time_nanos = unix_nano(from);
	p.duration_nanos = (to - from).count();
	for (const auto& v : vals) {
		p.samples.push_back(pprof::Sample{flame::reverse(chain_path(v)),
		                                  {static_cast<int64_t>(v.total_ns), static_cast<int64_t>(v.count)},
		                                  {{"comm", v.comm}}});
	}
	return p;
}

std::vector<CausePath> Service::causes(const storage::Filter& f, int depth, int limit) {
	return collapse_causes(reader_.offcpu_chains(storage::ChainQuery{f, depth, 0}), limit);
}

namespace {

class CausePaths {
public:
	void add(const std::string& comm, const std::vector<std::string>& stack, const std::vector<storage::Hop>& chain,
	         uint64_t total_ns, uint64_t count) {
		std::vector<std::string> path{comm};
		std::vector<uint64_t> waits;
		std::string key = comm;
		auto blocked = blocked_frame(stack);
		auto root = blocked;
		auto evidence = CauseEvidence::blocked_site;
		for (const auto& h : chain) {
			path.push_back(h.comm);
			waits.push_back(h.wait_ns);
			key += '\0';
			key += has_overlapping_wait(h) ? '1' : '0';
			key += h.comm;
			const bool has_wait_stack = !h.wait_stack.empty();
			root = h.comm + ": " + blocked_frame(has_wait_stack ? h.wait_stack : h.wake_stack);
			evidence = path.size() == 2 && !has_wait_stack ? CauseEvidence::observed_wakeup
			                                               : CauseEvidence::inferred_upstream;
		}
		key += '\x01';
		key += static_cast<char>(evidence);
		key += root;
		auto [it, inserted] = indices_.try_emplace(std::move(key), paths_.size());
		if (inserted) {
			paths_.push_back(CausePath{std::move(path), std::move(blocked), std::move(root), 0, 0,
			                           std::vector<uint64_t>(waits.size()), evidence});
		}
		auto& c = paths_[it->second];
		c.total_ns += total_ns;
		c.count += count;
		for (size_t i = 0; i < chain.size(); i++) {
			auto evidence = chain[i].wake_evidence;
			if (evidence == model::Evidence::unknown) {
				evidence = i == 0 ? model::Evidence::observed : model::Evidence::inferred;
			}
			if (evidence == model::Evidence::observed) {
				c.observed_hops++;
			} else {
				c.inferred_hops++;
			}
			if (has_overlapping_wait(chain[i])) {
				c.inferred_waits++;
			}
		}
		for (size_t i = 0; i < waits.size() && i < c.hops_wait.size(); i++) {
			c.hops_wait[i] += waits[i];
		}
	}

	std::vector<CausePath> finish(int limit) && {
		// wPerf-style cascaded re-distribution: aggregate downstream wait
		// time attributed to each terminal root cause across all paths.
		std::unordered_map<std::string, uint64_t> root_impact;
		root_impact.reserve(paths_.size());
		for (const auto& p : paths_) {
			uint64_t weight_ns = p.total_ns;
			if (!p.hops_wait.empty() && p.hops_wait.back() > 0 && p.hops_wait.back() < weight_ns) {
				weight_ns = p.hops_wait.back();
			}
			root_impact[p.root] += weight_ns;
		}
		for (auto& p : paths_) {
			p.cascaded_impact_ns = std::max(p.total_ns, root_impact[p.root]);
		}
		std::stable_sort(paths_.begin(), paths_.end(),
		                 [](const auto& a, const auto& b) { return a.total_ns > b.total_ns; });
		return storage::limit(std::move(paths_), limit);
	}

private:
	std::unordered_map<std::string, size_t> indices_;
	std::vector<CausePath> paths_;
};

}  // namespace

std::vector<CausePath> collapse_causes(const std::vector<storage::ChainValue>& vals, int limit) {
	CausePaths causes;
	for (const auto& v : vals) {
		causes.add(v.comm, v.stack, v.chain, v.total_ns, v.count);
	}
	return std::move(causes).finish(limit);
}

std::string blocked_frame(const std::vector<std::string>& stack) {
	static const std::unordered_set<std::string_view> generic = {
	        "schedule",
	        "__schedule",
	        "schedule_preempt_disabled",
	        "schedule_timeout",
	        "schedule_hrtimeout_range",
	        "schedule_hrtimeout_range_clock",
	        "io_schedule",
	        "try_to_wake_up",
	        "wake_up_process",
	        "wake_up_q",
	        "wake_up_state",
	        "__wake_up_common",
	        "__wake_up_common_lock",
	        "__wake_up",
	        "__wake_up_sync_key",
	        "autoremove_wake_function",
	        "default_wake_function",
	        "pollwake",
	};
	for (const auto& f : stack) {
		if (f.empty() || f == "[unknown]") {
			continue;
		}
		std::string_view name = f;
		if (auto i = name.rfind('`'); i != std::string_view::npos) {
			name = name.substr(i + 1);
		}
		if (generic.contains(name)) {
			continue;
		}
		return f;
	}
	if (!stack.empty() && !stack[0].empty()) {
		return stack[0];
	}
	return "[unknown]";
}

namespace {

Duration clip(Time s, Time e, Time lo, Time hi) {
	s = std::max(s, lo);
	e = std::min(e, hi);
	if (e <= s) {
		return Duration(0);
	}
	return e - s;
}

using SpanIndex = std::unordered_map<std::string, size_t>;

std::vector<size_t> span_order(const std::vector<tracing::Span>& spans, SpanIndex& index) {
	for (size_t i = 0; i < spans.size(); ++i) {
		const auto& span = spans[i];
		if (!is_lower_hex(span.span_id, 16) || span.span_id == "0000000000000000" || span.start < Time{} ||
		    span.end < span.start || !index.emplace(span.span_id, i).second)
			throw tracing::PartialResponse();
	}
	std::vector<size_t> children(spans.size()), order;
	for (const auto& span : spans)
		if (auto parent = index.find(span.parent_id); parent != index.end())
			++children[parent->second];
	for (size_t i = 0; i < spans.size(); ++i)
		if (!children[i])
			order.push_back(i);
	for (size_t i = 0; i < order.size(); ++i)
		if (auto p = index.find(spans[order[i]].parent_id); p != index.end() && !--children[p->second])
			order.push_back(p->second);
	if (order.size() != spans.size())
		throw tracing::PartialResponse();
	return order;
}

}  // namespace

TraceReport Service::trace_report(tracing::Backend* backend, const std::string& trace_id, const storage::Filter& f,
                                  int limit) {
	storage::EventQuery eq;
	eq.filter = f;
	eq.trace_id = trace_id;
	TraceReport rep;
	rep.trace_id = trace_id;
	SpanIndex idx;
	std::vector<size_t> order;
	if (!backend) {
		rep.partial = "no trace backend configured";
	} else {
		try {
			auto spans = backend->trace(trace_id);
			if (spans.empty())
				throw tracing::NotFound();
			order = span_order(spans, idx);
			rep.spans.reserve(spans.size());
			for (auto& span : spans) {
				const auto duration = static_cast<uint64_t>(span.duration().count());
				rep.spans.push_back({std::move(span), duration});
			}
			rep.trace_status = TraceStatus::available;
		} catch (const tracing::NotFound&) {
			rep.trace_status = TraceStatus::not_found;
			rep.partial = "trace not found";
		} catch (const tracing::PermissionDenied&) {
			rep.trace_status = TraceStatus::denied;
			rep.partial = "trace backend denied access";
		} catch (const tracing::PartialResponse&) {
			rep.trace_status = TraceStatus::partial;
			rep.partial = "incomplete or conflicting trace response";
			idx.clear();
		} catch (const std::exception&) {
			rep.trace_status = TraceStatus::unavailable;
			rep.partial = "trace backend unavailable";
		}
	}
	CausePaths causes;
	size_t linked = 0, unmatched = 0;
	try {
		reader_.visit_events(eq, [&](storage::Event e) {
			if (e.end < e.start || e.start < Time{})
				throw Error("invalid event interval");
			const auto duration = static_cast<uint64_t>((e.end - e.start).count());
			rep.offcpu_total_ns += duration;
			causes.add(e.comm, e.stack, e.chain, duration, 1);
			const bool keep = limit <= 0 || linked + unmatched < static_cast<size_t>(limit);
			rep.details_truncated |= !keep;
			auto it = idx.find(e.span_id);
			if (it == idx.end()) {
				++unmatched;
				if (keep)
					rep.unattributed.push_back(std::move(e));
				return;
			}
			++linked;
			auto& target = rep.spans[it->second];
			target.self_offcpu_ns += clip(e.start, e.end, target.span.start, target.span.end).count();
			if (keep)
				target.events.push_back(std::move(e));
		});
		rep.causes = std::move(causes).finish(0);
		for (auto i : order) {
			auto& span = rep.spans[i];
			span.offcpu_ns += span.self_offcpu_ns;
			if (auto parent = idx.find(span.span.parent_id); parent != idx.end())
				rep.spans[parent->second].offcpu_ns += span.offcpu_ns;
		}
		if (linked || unmatched)
			rep.profile_status = ProfileStatus::available;
		if (rep.trace_status == TraceStatus::available || rep.trace_status == TraceStatus::not_found)
			rep.correlation = !linked     ? CorrelationStatus::unlinked
			                  : unmatched ? CorrelationStatus::partial
			                              : CorrelationStatus::linked;
	} catch (const Error&) {
		rep.profile_status = ProfileStatus::unavailable;
		rep.unattributed.clear();
		rep.details_truncated = false;
		rep.offcpu_total_ns = 0;
		for (auto& span : rep.spans) {
			span.events.clear();
			span.self_offcpu_ns = span.offcpu_ns = 0;
		}
		if (!rep.partial.empty())
			rep.partial += ", ";
		rep.partial += "profile backend unavailable";
	}
	std::stable_sort(rep.spans.begin(), rep.spans.end(),
	                 [](const auto& a, const auto& b) { return a.span.start < b.span.start; });
	return rep;
}

Json to_json(const CausePath& c) {
	Json j;
	j["path"] = c.path;
	j["blocked_in"] = c.blocked;
	j["root_cause"] = c.root;
	switch (c.evidence) {
		case CauseEvidence::blocked_site:
			j["cause_evidence"] = "blocked_site";
			break;
		case CauseEvidence::observed_wakeup:
			j["cause_evidence"] = "observed_wakeup";
			break;
		case CauseEvidence::inferred_upstream:
			j["cause_evidence"] = "inferred_upstream";
			break;
	}
	j["total_ns"] = c.total_ns;
	j["count"] = c.count;
	j["hop_wait_ns"] = c.hops_wait;
	if (c.cascaded_impact_ns > 0) {
		j["cascaded_impact_ns"] = c.cascaded_impact_ns;
	}
	j["observed_hops"] = c.observed_hops;
	j["inferred_hops"] = c.inferred_hops;
	j["inferred_waits"] = c.inferred_waits;
	auto evidence_total = static_cast<uint64_t>(c.observed_hops) + c.inferred_hops + c.inferred_waits;
	j["confidence"] = evidence_total == 0 ? 100 : (100 * c.observed_hops / evidence_total);
	return j;
}

Json to_json(const std::vector<CausePath>& cs) {
	auto arr = Json::array();
	for (const auto& c : cs) {
		arr.push_back(to_json(c));
	}
	return arr;
}

Json to_json(const TraceReport& r) {
	Json j;
	j["trace_id"] = r.trace_id;
	static constexpr std::array traces = {"AVAILABLE",         "NOT_CONFIGURED", "NOT_FOUND",
	                                      "PERMISSION_DENIED", "PARTIAL",        "TRACE_BACKEND_UNAVAILABLE"};
	static constexpr std::array profiles = {"AVAILABLE", "NOT_FOUND", "PROFILE_BACKEND_UNAVAILABLE"};
	static constexpr std::array links = {"LINKED", "UNLINKED", "PARTIAL", "UNKNOWN"};
	j["trace_status"] = traces.at(static_cast<size_t>(r.trace_status));
	j["profile_status"] = profiles.at(static_cast<size_t>(r.profile_status));
	j["correlation_status"] = links.at(static_cast<size_t>(r.correlation));
	j["details_truncated"] = r.details_truncated;
	if (!r.spans.empty()) {
		auto& arr = j["spans"] = Json::array();
		for (const auto& s : r.spans) {
			Json sj;
			sj["span_id"] = s.span.span_id;
			if (!s.span.parent_id.empty()) {
				sj["parent_span_id"] = s.span.parent_id;
			}
			sj["name"] = s.span.name;
			if (!s.span.service.empty()) {
				sj["service"] = s.span.service;
			}
			sj["start"] = format_rfc3339nano(s.span.start);
			sj["end"] = format_rfc3339nano(s.span.end);
			if (!s.span.attrs.empty()) {
				sj["attributes"] = s.span.attrs;
			}
			sj["duration_ns"] = s.duration_ns;
			if (r.profile_status != ProfileStatus::unavailable) {
				sj["offcpu_ns"] = s.offcpu_ns;
				sj["self_offcpu_ns"] = s.self_offcpu_ns;
			}
			if (!s.events.empty()) {
				sj["events"] = to_json(s.events);
			}
			arr.push_back(std::move(sj));
		}
	}
	if (!r.unattributed.empty()) {
		j["unattributed_events"] = to_json(r.unattributed);
	}
	if (r.profile_status != ProfileStatus::unavailable) {
		j["offcpu_total_ns"] = r.offcpu_total_ns;
		j["causes"] = to_json(r.causes);
	}
	if (!r.partial.empty()) {
		j["partial"] = r.partial;
	}
	return j;
}

}  // namespace etrace::query
