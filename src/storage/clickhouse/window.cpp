#include <algorithm>
#include <set>
#include <tuple>
#include "platform/digest.h"
#include "storage/clickhouse/detail.h"
#include "storage/clickhouse/link_index.h"
#include "storage/window_stream.h"

namespace etrace::storage::clickhouse {
using namespace detail;
namespace {
namespace v1 = causality::v1;
using Keys = std::set<std::string>;
using Id = std::pair<std::string, uint64_t>;
// Keys restrict candidate I/O only. The solver rechecks the complete protobuf identities.
std::string membership_key(std::string_view digest) {
	return sha256_hex(std::format("membership/{}/{}", digest.size(), digest)).substr(0, 24);
}

void index_into(Keys& keys, const v1::Event& event) {
	auto add = [&](std::string_view raw) {
		if (keys.size() < 256)
			keys.insert(sha256_hex(raw).substr(0, 24));
	};
	if (event.has_topology_binding()) {
		add(event.topology_binding().resource_a().SerializeAsString());
		add(event.topology_binding().resource_b().SerializeAsString());
	}
	if (event.has_transfer_segment()) {
		add(event.transfer_segment().src().SerializeAsString());
		add(event.transfer_segment().dst().SerializeAsString());
	}
	if (event.has_actor())
		add(event.actor().SerializeAsString());
	if (event.has_lifecycle())
		add(event.lifecycle().resource().SerializeAsString());
	if (event.has_device_stall()) {
		add(event.device_stall().device().SerializeAsString());
		add(event.device_stall().physical_device().SerializeAsString());
	}
	for (auto& r : event.resources())
		add(r.SerializeAsString());
	for (auto& r : event.wait().prerequisites())
		add(r.SerializeAsString());
	for (auto& d : event.dependencies())
		if (d.has_resource())
			add(d.resource().SerializeAsString());
	if (event.has_group_membership() && keys.size() < 256)
		keys.insert(membership_key(event.group_membership().digest()));
	if (event.has_collective()) {
		auto& c = event.collective();
		add(std::format("group/{}/{}/{}/{}/{}/{}", c.group_uuid().size(), c.group_uuid(), c.membership_epoch(),
		                c.sequence_namespace().size(), c.sequence_namespace(), c.sequence()));
		if (!c.membership_ref().empty() && keys.size() < 256)
			keys.insert(membership_key(c.membership_ref()));
	}
}
std::string csv(const Keys& keys) {
	std::string out;
	for (auto& k : keys) {
		if (!out.empty())
			out += ',';
		out += k;
	}
	return out;
}
}  // namespace
std::string index_keys(const v1::Event& e) {
	Keys keys;
	index_into(keys, e);
	return csv(keys);
}

namespace {
void meter(ch::Query& query, const causality::Job& job) {
	const auto& usage = job.window_reads;
	if (!usage)
		return;
	++usage->queries;
	++usage->missing;
	query.OnProgress([usage, first = true](const ch::Progress& delta) mutable {
		if (first) {
			first = false;
			--usage->missing;
		}
		if (delta.bytes > UINT64_MAX - usage->bytes) {
			usage->saturated = true;
			usage->bytes = UINT64_MAX;
		} else {
			usage->bytes += delta.bytes;
		}
	});
}

std::string window_period(const v1::DiagnosisRequest& request) {
	return std::format(
	        " AND ((normalized=1 AND (event_time>={} OR event_end>{}) AND event_time<{}) OR (normalized=0 AND "
	        "received_ns>={} AND "
	        "received_ns-{}<=60000000000) OR (context_kind=2 AND gap_start>0 AND gap_start<{} AND gap_end>={}))",
	        request.begin_ns(), request.begin_ns(), request.end_ns(), request.begin_ns(), request.end_ns(),
	        request.end_ns(), request.begin_ns());
}
std::string placement(size_t shards, size_t segment) {
	if (!shards || shards > 512 || !segment || segment > 50000)
		throw Error("invalid fact partition");
	return std::format("cityHash64(source,intDiv(sequence,{}))%{}", segment, shards);
}
}  // namespace

causality::Inventory Store::inventory(std::string_view tenant, const causality::Job& job, size_t shards,
                                      size_t segment) {
	auto placement_sql = placement(shards, segment);
	auto table = fact_table(tenant, job.request.job_id());
	Where w;
	std::string trace =
	        job.trace_filter.empty() ? std::string{} : " AND trace_key=" + w.param("String", job.trace_filter);
	auto sql = std::format(
	        "SELECT bucket,count(),sum(size),lower(hex(SHA256(arrayStringConcat(arraySort(groupArray(h)))))) "
	        "FROM (SELECT DISTINCT toUInt64({}) AS bucket,lower(hex(SHA256(data))) AS h,length(data) AS size FROM "
	        "{} "
	        "WHERE tenant={} AND job={} AND received_ns<={}{}{}) GROUP BY bucket{}"
	        ",max_bytes_to_read=6442450944,max_rows_to_read=32000000,read_overflow_mode='throw',skip_unavailable_"
	        "shards=0",
	        placement_sql, table, w.param("String", std::string(tenant)), w.param("String", job.request.job_id()),
	        job.input_cutoff, window_period(job.request), trace, query_settings());
	causality::Inventory result;
	result.route = sha256_hex(table);
	result.partitions.resize(shards, {0, 0, sha256_hex("")});
	ch::Query query(sql);
	meter(query, job);
	query.SetParams(w.params);
	query.OnData([&](const ch::Block& b) {
		for (size_t i = 0; i < b.GetRowCount(); ++i) {
			auto& part = result.partitions.at(number_at<uint64_t>(b[0], i));
			if (part.rows)
				throw Error("duplicate fact partition");
			part = {number_at<uint64_t>(b[1], i), number_at<uint64_t>(b[2], i), string_at(b[3], i)};
		}
	});
	auto c = acquire();
	c->Select(query);
	ch::Query history(
	        std::format("SELECT 1 FROM {} WHERE tenant={} AND job={} AND received_ns<={} AND context_kind=1 AND "
	                    "event_time<{} LIMIT 1{},skip_unavailable_shards=0",
	                    table, sql_string(tenant), sql_string(job.request.job_id()), job.input_cutoff,
	                    job.request.begin_ns(), query_settings()));
	meter(history, job);
	history.OnData([&](const ch::Block& b) { result.has_lifetimes |= b.GetRowCount() > 0; });
	c->Select(history);
	c.done();
	return result;
}

v1::WindowInput Store::load_partition(std::string_view tenant, const causality::Job& job, size_t shards, size_t segment,
                                      size_t index, size_t events, size_t bytes) {
	if (index >= shards)
		throw Error("invalid leaf index");
	return read_window(tenant, job, events, bytes, std::format(" AND {}={}", placement(shards, segment), index),
	                   true);
}
v1::WindowInput Store::load_sources(std::string_view tenant, const causality::Job& job,
                                    const std::vector<std::string>& sources, size_t events, size_t bytes) {
	if (sources.empty() || sources.size() > 4096)
		throw Error("invalid target source count");
	std::string filter;
	for (const auto& id : sources) {
		if (id.empty() || id.size() > 256)
			throw Error("invalid source id");
		if (!filter.empty())
			filter += ',';
		filter += sql_string(id);
	}
	return read_window(tenant, job, events, bytes, " AND source IN (" + filter + ")", false);
}
v1::WindowInput Store::load(std::string_view tenant, const causality::Job& job, size_t max_events, size_t max_bytes) {
	return read_window(tenant, job, max_events, max_bytes, {}, false);
}

v1::WindowInput Store::read_window(std::string_view tenant, const causality::Job& job, size_t max_events,
                                   size_t max_bytes, const std::string& filter, bool leaf) {
	v1::WindowInput input;
	input.set_tenant(std::string(tenant));
	input.set_job_id(job.request.job_id());
	input.set_begin_ns(job.request.begin_ns());
	input.set_end_ns(job.request.end_ns());
	input.set_revision(job.revision);
	*input.mutable_target() = job.request.target();
	if (!max_events || !max_bytes || max_events > 50000 || max_bytes > (32ULL << 20))
		throw Error("invalid window storage bounds");
	auto table = fact_table(tenant, job.request.job_id());
	Where base;
	const auto scope =
	        std::format("tenant={} AND job={} AND received_ns<={}", base.param("String", std::string(tenant)),
	                    base.param("String", job.request.job_id()), job.input_cutoff);
	const auto period = window_period(job.request) + filter;
	const bool target = !input.target().source_instance().empty();
	const bool context_needed = !leaf && (target || job.request.has_impact());
	const auto trace =
	        job.trace_filter.empty() ? std::string{} : " AND trace_key=" + base.param("String", job.trace_filter);
	size_t bytes = 0;
	Keys seen, resources;
	std::set<Id> frontier;
	enum class Context { graph, lifetime, sequence };
	auto fetch = [&](Where& w, const std::string& predicate, const std::string& priority, size_t n,
	                 Context context = Context::graph) {
		const auto order = priority.empty() ? "source,sequence,data" : priority + ",source,sequence,data";
		auto sql = std::format(
		        "SELECT {}data FROM {} WHERE {}{} ORDER BY {} LIMIT "
		        "{}{},max_block_size=1024,skip_unavailable_shards=0",
		        filter.empty() ? "" : "DISTINCT ", table, scope, predicate, order, n + 1, query_settings());
		ch::Query q(sql);
		meter(q, job);
		q.SetParams(w.params);
		bool overflow = false;
		size_t count = 0, scanned = 0;
		q.OnData([&](const ch::Block& block) {
			for (size_t i = 0; !overflow && i < block.GetRowCount(); ++i) {
				++scanned;
				auto row = string_at(block[0], i);
				if (!seen.emplace(sha256_hex(row)).second)
					continue;
				if (count >= n ||
				    static_cast<size_t>(input.events_size() + input.lifecycle_context_size() +
				                        input.sequence_context_size()) >= max_events ||
				    row.size() > max_bytes - bytes) {
					overflow = true;
					break;
				}
				v1::Event e;
				if (!e.ParseFromString(row))
					throw Error("invalid persisted causality event");
				if (!leaf && e.has_topology_binding()) {
					const auto& b = e.topology_binding();
					if (b.observed_at_ns() > job.input_cutoff ||
					    b.valid_until_ns() <= input.begin_ns() ||
					    b.valid_from_ns() >= input.end_ns())
						continue;
				}
				const auto* field = e.GetDescriptor()->FindFieldByNumber(e.payload_case());
				if (e.contract_revision() > opts_.worker_contract_revision ||
				    (!opts_.worker_payloads.empty() &&
				     (!field || std::ranges::find(opts_.worker_payloads, field->name()) ==
				                        opts_.worker_payloads.end())))
					throw Error("unsupported window reader contract");
				if (context == Context::lifetime && !e.has_lifecycle())
					throw Error("unexpected lifecycle row");
				bytes += row.size();
				++count;
				if (context == Context::sequence) {
					*input.add_sequence_context() = std::move(e);
					continue;
				}
				if (context == Context::lifetime) {
					*input.add_lifecycle_context() = std::move(e);
					continue;
				}
				if (context_needed) {
					index_into(resources, e);
					for (auto& d : e.dependencies()) {
						if (frontier.size() >= 256)
							break;
						frontier.emplace(d.prerequisite().source_instance(),
						                 d.prerequisite().sequence());
						if (d.has_via_gate())
							frontier.emplace(d.via_gate().source_instance(),
							                 d.via_gate().sequence());
					}
				}
				*input.add_events() = std::move(e);
			}
		});
		auto conn = acquire();
		conn->Select(q);
		conn.done();
		return overflow || scanned > n;
	};
	bool oversized = false;
	if (target && !leaf && filter.empty() && opts_.single_scan_small_window) {
		BoundedWindowAccumulator stream_acc(max_events, max_bytes);
		auto sql = std::format(
		        "SELECT data FROM {} WHERE {}{} ORDER BY source,sequence,data LIMIT "
		        "{}{},max_block_size=1024,skip_unavailable_shards=0",
		        table, scope, period + trace, max_events + 1, query_settings());
		ch::Query q(sql);
		meter(q, job);
		q.SetParams(base.params);
		q.OnData([&](const ch::Block& block) {
			for (size_t i = 0; !stream_acc.oversized() && i < block.GetRowCount(); ++i)
				stream_acc.offer_raw_row(string_at(block[0], i));
		});
		auto conn = acquire();
		conn->Select(q);
		conn.done();
		oversized = stream_acc.oversized();
		if (!oversized) {
			for (const auto& row : stream_acc.unique_rows()) {
				seen.emplace(sha256_hex(row));
				v1::Event e;
				if (!e.ParseFromString(row))
					throw Error("invalid persisted causality event");
				if (!leaf && e.has_topology_binding()) {
					const auto& b = e.topology_binding();
					if (b.observed_at_ns() > job.input_cutoff ||
					    b.valid_until_ns() <= input.begin_ns() ||
					    b.valid_from_ns() >= input.end_ns())
						continue;
				}
				const auto* field = e.GetDescriptor()->FindFieldByNumber(e.payload_case());
				if (e.contract_revision() > opts_.worker_contract_revision ||
				    (!opts_.worker_payloads.empty() &&
				     (!field || std::ranges::find(opts_.worker_payloads, field->name()) ==
				                        opts_.worker_payloads.end())))
					throw Error("unsupported window reader contract");
				bytes += row.size();
				if (context_needed) {
					index_into(resources, e);
					for (auto& d : e.dependencies()) {
						if (frontier.size() >= 256)
							break;
						frontier.emplace(d.prerequisite().source_instance(),
						                 d.prerequisite().sequence());
						if (d.has_via_gate())
							frontier.emplace(d.via_gate().source_instance(),
							                 d.via_gate().sequence());
					}
				}
				*input.add_events() = std::move(e);
			}
		}
	} else {
		if (target && filter.empty()) {
			ch::Query size(std::format(
			        "SELECT count(),sum(bytes) FROM (SELECT length(data) AS bytes FROM {} WHERE {}{} LIMIT "
			        "{}){}",
			        table, scope, period + trace, max_events + 1, query_settings()));
			meter(size, job);
			size.SetParams(base.params);
			size.OnData([&](const ch::Block& block) {
				if (block.GetRowCount())
					oversized = number_at<uint64_t>(block[0], 0) > max_events ||
					            number_at<uint64_t>(block[1], 0) > max_bytes;
			});
			auto conn = acquire();
			conn->Select(size);
			conn.done();
		}
		if (!oversized)
			oversized = fetch(base, period + trace, target ? "" : "event_time DESC", max_events);
	}
	if (oversized)
		input.set_truncated(true);
	if (target && oversized && filter.empty()) {
		input.clear_events();
		input.set_targeted_slice(true);
		bytes = 0;
		seen.clear();
		frontier.clear();
		resources.clear();
		frontier.emplace(input.target().source_instance(), input.target().sequence());
		std::set<Id> visited;
		int64_t at = input.end_ns();
		for (size_t depth = 0;
		     depth < 8 && !frontier.empty() && static_cast<size_t>(input.events_size()) < max_events; ++depth) {
			Where w = base;
			std::string terms;
			for (auto& id : frontier) {
				if (!visited.emplace(id).second)
					continue;
				if (!terms.empty())
					terms += ',';
				terms += std::format("({},{})", w.param("String", id.first), id.second);
			}
			frontier.clear();
			if (terms.empty())
				break;
			fetch(w, period + " AND (source,sequence) IN (" + terms + ")", "", max_events);
			if (!depth && input.events_size() && input.events(0).stamp().has_normalized_ns())
				at = input.events(0).stamp().normalized_ns();
		}
		auto left = [&] { return max_events - static_cast<size_t>(input.events_size()); };
		if (left()) {
			Where w = base;
			fetch(w, period + " AND context_kind=2", "event_time DESC", std::min<size_t>(128, left() / 8));
		}
		const auto nearest = std::format("abs(toInt128(event_time)-toInt128({}))", at);
		Keys expanded;
		for (size_t round = 0; round < 4 && left() && !resources.empty() && expanded != resources; ++round) {
			Where w = base;
			Keys new_keys;
			for (auto& k : resources)
				if (!expanded.contains(k))
					new_keys.insert(k);
			expanded = resources;
			auto keys = w.param("String", csv(new_keys));
			fetch(w, period + " AND hasAny(splitByChar(',',links),splitByChar(','," + keys + "))", nearest,
			      left());
		}
		if (left())
			fetch(base, period, nearest, left());
	}
	if (context_needed) {
		Keys snapshots;
		for (const auto& event : input.events()) {
			if (!event.has_collective() || event.collective().membership_ref().empty())
				continue;
			snapshots.insert(membership_key(event.collective().membership_ref()));
			if (snapshots.size() > 256) {
				input.set_truncated(true);
				break;
			}
		}
		if (!snapshots.empty()) {
			Where w = base;
			auto keys = w.param("String", csv(snapshots));
			auto filter = std::format(
			        " AND payload_kind='group_membership' AND "
			        "hasAny(splitByChar(',',links),splitByChar(',',{}))",
			        keys);
			if (fetch(w, filter, "", max_events))
				input.set_truncated(true);
		}
	}
	if (context_needed && !resources.empty()) {
		auto keys = base.param("String", csv(resources));
		const auto lookback = std::max<int64_t>(0, input.begin_ns() - 86400000000000LL);
		auto outside = std::format(
		        " AND normalized=1 AND context_kind=1 AND event_time>={} AND event_time<{} AND "
		        "hasAny(splitByChar(',',links),splitByChar(',',{}))",
		        lookback, input.begin_ns(), keys);
		if (fetch(base, outside, "event_time DESC", std::min<size_t>(1024, max_events), Context::lifetime))
			input.set_truncated(true);
	}
	if (context_needed && !input.truncated()) {
		// A closed interval is emitted after its completion transition, but indexed by start time.
		std::vector<Id> ordered;
		for (const auto& event : input.events())
			ordered.emplace_back(event.id().source_instance(), event.id().sequence());
		std::ranges::sort(ordered);
		Where w = base;
		std::string terms;
		size_t count = 0;
		for (size_t i = 1; i < ordered.size(); ++i) {
			auto& [source, last] = ordered[i];
			auto& [prior, first] = ordered[i - 1];
			if (source != prior || last <= first || last - first <= 1)
				continue;
			if (last - first > 513 - count)
				break;
			auto parameter = w.param("String", source);
			for (auto seq = first + 1; seq < last; ++seq) {
				if (!terms.empty())
					terms += ',';
				terms += std::format("({},{})", parameter, seq);
				++count;
			}
		}
		if (count) {
			auto predicate = std::format(
			        " AND (source,sequence) IN ({}) AND normalized=1 AND (event_time<{} OR event_time>={})",
			        terms, input.begin_ns(), input.end_ns());
			if (fetch(w, predicate, "", 512, Context::sequence)) {
				input.clear_sequence_context();
				input.set_truncated(true);
			}
		}
	}
	// Pin the highest included observation. Updating the server cutoff without new facts must not
	// change the input hash or publish another revision.
	for (const auto& event : input.events())
		if (event.has_topology_binding())
			input.set_input_cutoff_ns(
			        std::max(input.input_cutoff_ns(), event.topology_binding().observed_at_ns()));
	return input;
}
}  // namespace etrace::storage::clickhouse
