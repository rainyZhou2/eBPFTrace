#include "storage/clickhouse/clickhouse.h"

#include <clickhouse/client.h>
#include <openssl/ssl.h>

#include <algorithm>
#include <chrono>
#include <format>
#include <map>

#include "platform/hex.h"
#include "storage/clickhouse/detail.h"

namespace ch = ::clickhouse;

namespace etrace::storage::clickhouse {

namespace {

using namespace detail;

ch::Endpoint endpoint(const std::string& addr) {
	auto colon = addr.rfind(':');
	auto bracket = addr.find(']');
	if (colon == std::string::npos || (bracket != std::string::npos && bracket > colon)) {
		return ch::Endpoint{addr, 9000};
	}
	auto host = addr.substr(0, colon);
	if (host.size() >= 2 && host.front() == '[' && host.back() == ']') {
		host = host.substr(1, host.size() - 2);
	}
	return ch::Endpoint{host, static_cast<uint16_t>(std::stoi(addr.substr(colon + 1)))};
}

std::shared_ptr<ch::ColumnArray> array_of(const ch::ColumnRef& col) {
	auto a = col->As<ch::ColumnArray>();
	if (!a) {
		throw Error(std::format("clickhouse: column type {} is not an array", col->Type()->GetName()));
	}
	return a;
}

std::vector<std::string> strings_at(const ch::ColumnRef& col, size_t row) {
	auto items = array_of(col)->GetAsColumn(row);
	std::vector<std::string> out;
	if (auto s = items->As<ch::ColumnString>()) {
		out.reserve(s->Size());
		for (size_t i = 0; i < s->Size(); i++) {
			out.emplace_back(s->At(i));
		}
	} else if (auto lc = items->As<LcString>()) {
		for (size_t i = 0; i < lc->Size(); i++) {
			out.emplace_back(lc->At(i));
		}
	} else {
		throw Error(std::format("clickhouse: column type {} is not a string array", col->Type()->GetName()));
	}
	return out;
}

std::vector<std::vector<std::string>> nested_at(const ch::ColumnRef& col, size_t row) {
	auto outer = array_of(col)->GetAsColumn(row);
	std::vector<std::vector<std::string>> out;
	for (size_t i = 0; i < outer->Size(); i++) {
		out.push_back(strings_at(outer, i));
	}
	return out;
}

template <class T>
std::vector<T> numbers_at(const ch::ColumnRef& col, size_t row) {
	auto items = array_of(col)->GetAsColumn(row)->As<ch::ColumnVector<T>>();
	if (!items) {
		throw Error(std::format("clickhouse: column type {} has unexpected elements", col->Type()->GetName()));
	}
	std::vector<T> out;
	for (size_t i = 0; i < items->Size(); i++) {
		out.push_back(items->At(i));
	}
	return out;
}

model::Evidence evidence(uint8_t value) {
	switch (value) {
		case static_cast<uint8_t>(model::Evidence::observed):
			return model::Evidence::observed;
		case static_cast<uint8_t>(model::Evidence::inferred):
			return model::Evidence::inferred;
		default:
			return model::Evidence::unknown;
	}
}

// ChainColumns holds the parallel arrays a causal chain is stored in.
struct ChainColumns {
	std::shared_ptr<ch::ColumnArrayT<LcString>> comm = std::make_shared<ch::ColumnArrayT<LcString>>();
	std::shared_ptr<ch::ColumnArrayT<ch::ColumnUInt32>> pid =
	        std::make_shared<ch::ColumnArrayT<ch::ColumnUInt32>>();
	std::shared_ptr<ch::ColumnArrayT<ch::ColumnArrayT<ch::ColumnString>>> wake =
	        std::make_shared<ch::ColumnArrayT<ch::ColumnArrayT<ch::ColumnString>>>();
	std::shared_ptr<ch::ColumnArrayT<ch::ColumnArrayT<ch::ColumnString>>> wait =
	        std::make_shared<ch::ColumnArrayT<ch::ColumnArrayT<ch::ColumnString>>>();
	std::shared_ptr<ch::ColumnArrayT<ch::ColumnUInt64>> wait_ns =
	        std::make_shared<ch::ColumnArrayT<ch::ColumnUInt64>>();
	std::shared_ptr<ch::ColumnArrayT<ch::ColumnString>> trace =
	        std::make_shared<ch::ColumnArrayT<ch::ColumnString>>();
	std::shared_ptr<ch::ColumnArrayT<ch::ColumnString>> span =
	        std::make_shared<ch::ColumnArrayT<ch::ColumnString>>();
	std::shared_ptr<ch::ColumnArrayT<ch::ColumnUInt8>> wake_evidence =
	        std::make_shared<ch::ColumnArrayT<ch::ColumnUInt8>>();
	std::shared_ptr<ch::ColumnArrayT<ch::ColumnUInt8>> wait_evidence =
	        std::make_shared<ch::ColumnArrayT<ch::ColumnUInt8>>();

	void append(const std::vector<model::Hop>& c) {
		std::vector<std::string> comms, traces, spans;
		std::vector<uint32_t> pids;
		std::vector<std::vector<std::string>> wakes, waits;
		std::vector<uint64_t> ns;
		std::vector<uint8_t> wake_ev, wait_ev;
		for (const auto& h : c) {
			comms.push_back(h.task.comm);
			pids.push_back(h.task.pid);
			wakes.push_back(model::symbols(h.wake_stack));
			waits.push_back(model::symbols(h.wait_stack));
			ns.push_back(h.wait_ns);
			traces.push_back(h.trace.trace_id_hex());
			spans.push_back(h.trace.span_id_hex());
			wake_ev.push_back(static_cast<uint8_t>(h.wake_evidence));
			wait_ev.push_back(static_cast<uint8_t>(h.wait_evidence));
		}
		comm->Append(comms);
		pid->Append(pids);
		wake->Append(wakes);
		wait->Append(waits);
		wait_ns->Append(ns);
		trace->Append(traces);
		span->Append(spans);
		wake_evidence->Append(wake_ev);
		wait_evidence->Append(wait_ev);
	}

	void add_to(ch::Block& b) const {
		b.AppendColumn("chain_comm", comm);
		b.AppendColumn("chain_pid", pid);
		b.AppendColumn("chain_wake_stack", wake);
		b.AppendColumn("chain_wait_stack", wait);
		b.AppendColumn("chain_wait_ns", wait_ns);
		b.AppendColumn("chain_trace_id", trace);
		b.AppendColumn("chain_span_id", span);
		b.AppendColumn("chain_wake_evidence", wake_evidence);
		b.AppendColumn("chain_wait_evidence", wait_evidence);
	}
};

struct PodColumns {
	std::shared_ptr<ch::ColumnString> uid = std::make_shared<ch::ColumnString>();
	std::shared_ptr<LcString> pod = std::make_shared<LcString>();
	std::shared_ptr<LcString> ns = std::make_shared<LcString>();
	std::shared_ptr<LcString> container = std::make_shared<LcString>();

	void append(const model::PodRef& p) {
		uid->Append(p.uid);
		pod->Append(p.name);
		ns->Append(p.ns);
		container->Append(p.container);
	}

	void add_to(ch::Block& b) const {
		b.AppendColumn("pod_uid", uid);
		b.AppendColumn("pod", pod);
		b.AppendColumn("namespace", ns);
		b.AppendColumn("container", container);
	}
};

Where build_where(const Filter& f, const std::string& start_col, const std::string& end_col) {
	Where w;
	if (!is_zero(f.from)) {
		w.conds.push_back(std::format("{} >= fromUnixTimestamp64Nano({}, 'UTC')", end_col,
		                              w.param("Int64", std::to_string(unix_nano(f.from)))));
	}
	if (!is_zero(f.to)) {
		w.conds.push_back(std::format("{} <= fromUnixTimestamp64Nano({}, 'UTC')", start_col,
		                              w.param("Int64", std::to_string(unix_nano(f.to)))));
	}
	auto eq = [&](const std::string& col, const std::string& v) {
		if (!v.empty()) {
			w.conds.push_back(std::format("{} = {}", col, w.param("String", v)));
		}
	};
	eq("node", f.node);
	eq("comm", f.comm);
	if (f.pid != 0) {
		w.conds.push_back(std::format("pid = {}", w.param("UInt32", std::to_string(f.pid))));
	}
	eq("container_id", f.container_id);
	eq("namespace", f.ns);
	eq("pod", f.pod);
	for (const auto& [k, v] : f.labels) {
		auto pk = w.param("String", k);
		w.conds.push_back(std::format("labels[{}] = {}", pk, w.param("String", v)));
	}
	return w;
}

int limit_of(int n) {
	return n <= 0 || n > 100000 ? 10000 : n;
}

constexpr const char* kSampleColumns =
        "batch_id, window_start, window_end, node, agent_id, labels, pid, tid, comm, container_id, reason, stack, "
        "chain_comm, chain_pid, chain_wake_stack, chain_wait_stack, chain_wait_ns, chain_trace_id, chain_span_id, "
        "chain_wake_evidence, chain_wait_evidence, blocked_ns, count, pod_uid, pod, namespace, container";
constexpr const char* kEventColumns =
        "batch_id, node, agent_id, labels, trace_id, span_id, start_time, end_time, duration_ns, pid, tid, comm, "
        "container_id, reason, stack, chain_comm, chain_pid, chain_wake_stack, chain_wait_stack, chain_wait_ns, "
        "chain_trace_id, chain_span_id, chain_wake_evidence, chain_wait_evidence, pod_uid, pod, namespace, "
        "container, gpu_stream, gpu_launches, evidence_tenant, evidence_job, evidence_id";
constexpr const char* kSpanColumns =
        "batch_id, trace_id, span_id, parent_id, service, name, start_time, end_time, duration_ns, attrs";

}  // namespace

Store::Store(Options o) : opts_(std::move(o)) {
	auto db = quote_ident(opts_.database) + ".";
	samples_ = db + quote_ident(opts_.samples_table);
	events_ = db + quote_ident(opts_.events_table);
	spans_ = db + quote_ident(opts_.spans_table);
	if (!opts_.live_routes.empty())
		opts_.validate();
	if (opts_.auto_migrate) {
		migrate();
	}
	if (!opts_.live_routes.empty())
		verify_routes();
}

Store::~Store() {
	close();
}

std::string Store::query_settings() const {
	auto seconds = std::max<int64_t>(1, std::chrono::ceil<std::chrono::seconds>(opts_.max_execution_time).count());
	return std::format(
	        " SETTINGS max_execution_time = {}, max_memory_usage = {}, max_rows_to_group_by = {}, "
	        "group_by_overflow_mode = 'throw'",
	        seconds, opts_.max_memory_usage, opts_.max_rows_to_group_by);
}

std::unique_ptr<ch::Client> Store::connect(Duration dial, Duration io) {
	ch::ClientOptions co;
	std::vector<ch::Endpoint> eps;
	for (const auto& a : opts_.addrs) {
		eps.push_back(endpoint(a));
	}
	auto ms = [](Duration d) { return std::chrono::duration_cast<std::chrono::milliseconds>(d); };
	co.SetEndpoints(eps)
	        .SetUser(opts_.username.empty() ? "default" : opts_.username)
	        .SetPassword(opts_.password)
	        .SetCompressionMethod(ch::CompressionMethod::LZ4)
	        .SetConnectionConnectTimeout(ms(dial))
	        .SetConnectionRecvTimeout(ms(io))
	        .SetConnectionSendTimeout(ms(io))
	        .SetSendRetries(1);
	try {
		if (!opts_.tls_ca_file.empty()) {
			ch::ClientOptions::SSLOptions ssl;
			ssl.SetPathToCAFiles({opts_.tls_ca_file}).SetMinProtocolVersion(TLS1_2_VERSION);
			co.SetSSLOptions(ssl);
		}
		return std::make_unique<ch::Client>(co);
	} catch (const std::exception& e) {
		throw Error(std::format("open clickhouse: {}", e.what()));
	}
}

Store::Lease Store::acquire() {
	{
		std::unique_lock lock(mu_);
		if (!cv_.wait_for(lock, opts_.query_timeout,
		                  [this] { return closed_ || !idle_.empty() || open_ < opts_.max_open_conns; })) {
			throw Error("clickhouse: no free connection");
		}
		if (closed_) {
			throw Error("clickhouse: store closed");
		}
		if (!idle_.empty()) {
			auto c = std::move(idle_.back());
			idle_.pop_back();
			return Lease(*this, std::move(c));
		}
		open_++;
	}
	try {
		return Lease(*this, connect(opts_.dial_timeout, opts_.query_timeout));
	} catch (...) {
		give_back(nullptr);
		throw;
	}
}

void Store::give_back(std::unique_ptr<ch::Client> c) {
	{
		std::lock_guard lock(mu_);
		if (c && !closed_) {
			idle_.push_back(std::move(c));
		} else {
			open_--;
		}
	}
	cv_.notify_one();
}

void Store::execute(const std::string& sql) {
	auto c = acquire();
	c->Execute(ch::Query(sql));
	c.done();
}

void Store::migrate() {
	for (const auto& stmt : schema_statements(opts_)) {
		try {
			execute(stmt);
		} catch (const std::exception& e) {
			throw Error(std::format("migrate: {}", e.what()));
		}
	}
}

void Store::write_batch(const model::Batch& b) {
	auto labels = b.resource.labels;
	auto insert = [&](const std::string& table, const char* columns, const std::string& token, ch::Block& block) {
		std::string sql = std::format(
		        "INSERT INTO {} ({}) SETTINGS insert_deduplicate = 1, insert_deduplication_token = {}", table,
		        columns, sql_string(token));
		if (!opts_.cluster.empty()) {
			sql += ", insert_distributed_sync = 1";
		}
		sql += " VALUES";
		auto c = acquire();
		try {
			c->BeginInsert(sql);
			c->SendInsertBlock(block);
			c->EndInsert();
		} catch (const std::exception& e) {
			throw Error(std::format("send {}: {}", table, e.what()));
		}
		c.done();
	};
	auto label_col = [&] {
		return std::make_shared<ch::ColumnMapT<LcString, ch::ColumnString>>(
		        std::make_shared<LcString>(), std::make_shared<ch::ColumnString>());
	};
	if (!b.offcpu.empty()) {
		ch::Block block;
		auto batch_id = std::make_shared<ch::ColumnString>();
		auto ws = std::make_shared<ch::ColumnDateTime64>(9, "UTC");
		auto we = std::make_shared<ch::ColumnDateTime64>(9, "UTC");
		auto node = std::make_shared<LcString>();
		auto agent = std::make_shared<ch::ColumnString>();
		auto lbl = label_col();
		auto pid = std::make_shared<ch::ColumnUInt32>();
		auto tid = std::make_shared<ch::ColumnUInt32>();
		auto comm = std::make_shared<LcString>();
		auto cid = std::make_shared<ch::ColumnString>();
		auto reason = std::make_shared<LcString>();
		auto stack = std::make_shared<ch::ColumnArrayT<ch::ColumnString>>();
		auto blocked = std::make_shared<ch::ColumnUInt64>();
		auto count = std::make_shared<ch::ColumnUInt64>();
		ChainColumns chain;
		PodColumns pod;
		for (const auto& s : b.offcpu) {
			batch_id->Append(b.id);
			ws->Append(unix_nano(b.window_start));
			we->Append(unix_nano(b.window_end));
			node->Append(b.resource.node);
			agent->Append(b.resource.agent_id);
			lbl->Append(labels);
			pid->Append(s.task.pid);
			tid->Append(s.task.tid);
			comm->Append(s.task.comm);
			cid->Append(s.task.container_id);
			reason->Append(model::to_string(s.reason));
			stack->Append(model::symbols(s.stack));
			chain.append(s.chain);
			blocked->Append(s.blocked_ns);
			count->Append(s.count);
			pod.append(s.task.pod);
		}
		block.AppendColumn("batch_id", batch_id);
		block.AppendColumn("window_start", ws);
		block.AppendColumn("window_end", we);
		block.AppendColumn("node", node);
		block.AppendColumn("agent_id", agent);
		block.AppendColumn("labels", lbl);
		block.AppendColumn("pid", pid);
		block.AppendColumn("tid", tid);
		block.AppendColumn("comm", comm);
		block.AppendColumn("container_id", cid);
		block.AppendColumn("reason", reason);
		block.AppendColumn("stack", stack);
		chain.add_to(block);
		block.AppendColumn("blocked_ns", blocked);
		block.AppendColumn("count", count);
		pod.add_to(block);
		insert(samples_, kSampleColumns, b.id + ":samples", block);
	}
	if (!b.events.empty()) {
		ch::Block block;
		auto batch_id = std::make_shared<ch::ColumnString>();
		auto node = std::make_shared<LcString>();
		auto agent = std::make_shared<ch::ColumnString>();
		auto lbl = label_col();
		auto trace = std::make_shared<ch::ColumnString>();
		auto span = std::make_shared<ch::ColumnString>();
		auto start = std::make_shared<ch::ColumnDateTime64>(9, "UTC");
		auto end = std::make_shared<ch::ColumnDateTime64>(9, "UTC");
		auto dur = std::make_shared<ch::ColumnUInt64>();
		auto pid = std::make_shared<ch::ColumnUInt32>();
		auto tid = std::make_shared<ch::ColumnUInt32>();
		auto comm = std::make_shared<LcString>();
		auto cid = std::make_shared<ch::ColumnString>();
		auto reason = std::make_shared<LcString>();
		auto stack = std::make_shared<ch::ColumnArrayT<ch::ColumnString>>();
		auto tenant = std::make_shared<ch::ColumnString>();
		auto job = std::make_shared<ch::ColumnString>();
		auto identity = std::make_shared<ch::ColumnString>();
		auto gpu_stream = std::make_shared<ch::ColumnUInt64>();
		auto gpu_launches = std::make_shared<ch::ColumnUInt32>();
		ChainColumns chain;
		PodColumns pod;
		for (const auto& e : b.events) {
			batch_id->Append(b.id);
			node->Append(b.resource.node);
			agent->Append(b.resource.agent_id);
			lbl->Append(labels);
			trace->Append(e.trace.trace_id_hex());
			span->Append(e.trace.span_id_hex());
			start->Append(unix_nano(e.start));
			end->Append(unix_nano(e.end));
			dur->Append(static_cast<uint64_t>(e.duration().count()));
			pid->Append(e.task.pid);
			tid->Append(e.task.tid);
			comm->Append(e.task.comm);
			cid->Append(e.task.container_id);
			reason->Append(model::to_string(e.reason));
			stack->Append(model::symbols(e.stack));
			chain.append(e.chain);
			pod.append(e.task.pod);
			gpu_stream->Append(e.gpu.stream);
			gpu_launches->Append(e.gpu.launches);
			tenant->Append(e.evidence_id.empty() ? "" : b.evidence_tenant);
			job->Append(e.evidence_id.empty() ? "" : b.evidence_job);
			identity->Append(e.evidence_id);
		}
		block.AppendColumn("batch_id", batch_id);
		block.AppendColumn("node", node);
		block.AppendColumn("agent_id", agent);
		block.AppendColumn("labels", lbl);
		block.AppendColumn("trace_id", trace);
		block.AppendColumn("span_id", span);
		block.AppendColumn("start_time", start);
		block.AppendColumn("end_time", end);
		block.AppendColumn("duration_ns", dur);
		block.AppendColumn("pid", pid);
		block.AppendColumn("tid", tid);
		block.AppendColumn("comm", comm);
		block.AppendColumn("container_id", cid);
		block.AppendColumn("reason", reason);
		block.AppendColumn("stack", stack);
		chain.add_to(block);
		pod.add_to(block);
		block.AppendColumn("gpu_stream", gpu_stream);
		block.AppendColumn("gpu_launches", gpu_launches);
		block.AppendColumn("evidence_tenant", tenant);
		block.AppendColumn("evidence_job", job);
		block.AppendColumn("evidence_id", identity);
		insert(events_, kEventColumns, b.id + ":events", block);
	}
}

std::vector<ChainValue> Store::offcpu_chains(const ChainQuery& q) {
	auto w = build_where(q.filter, "window_start", "window_end");
	int depth = q.depth < 0 || q.depth > 16 ? 16 : q.depth;
	// An overlapping wait can have a duration even when stack capture failed.
	auto sql = std::format(R"(SELECT toString(comm) AS c, stack,
	CAST(arraySlice(chain_comm, 1, {0}) AS Array(String)) AS cc,
	arraySlice(chain_wake_stack, 1, {0}) AS cwk,
	arraySlice(chain_wait_stack, 1, {0}) AS cwt,
	sumForEach(arraySlice(chain_wait_ns, 1, {0})) AS cwn,
	sum(blocked_ns), sum(count),
	any(arraySlice(chain_wake_evidence, 1, {0})) AS cwe,
	any(arraySlice(chain_wait_evidence, 1, {0})) AS cwte
FROM {1} {2}
GROUP BY c, stack, cc, cwk, cwt,
	arrayMap(i -> chain_wait_ns[i] > 0 OR notEmpty(cwt[i]), arrayEnumerate(cc))
ORDER BY 7 DESC
LIMIT {3})",
	                       depth, samples_, w.sql(), limit_of(q.limit));
	sql += query_settings();
	std::vector<ChainValue> out;
	ch::Query query(sql);
	query.SetParams(w.params);
	query.OnData([&](const ch::Block& b) {
		for (size_t r = 0; r < b.GetRowCount(); r++) {
			ChainValue v;
			v.comm = string_at(b[0], r);
			v.stack = strings_at(b[1], r);
			auto comms = strings_at(b[2], r);
			auto wake = nested_at(b[3], r);
			auto wait = nested_at(b[4], r);
			auto ns = numbers_at<uint64_t>(b[5], r);
			v.total_ns = number_at<uint64_t>(b[6], r);
			v.count = number_at<uint64_t>(b[7], r);
			auto wake_evidence = numbers_at<uint8_t>(b[8], r);
			auto wait_evidence = numbers_at<uint8_t>(b[9], r);
			for (size_t i = 0; i < comms.size(); i++) {
				Hop h;
				h.comm = comms[i];
				h.wake_stack = i < wake.size() ? wake[i] : std::vector<std::string>{};
				h.wait_stack = i < wait.size() ? wait[i] : std::vector<std::string>{};
				h.wait_ns = i < ns.size() ? ns[i] : 0;
				h.wake_evidence = evidence(i < wake_evidence.size() ? wake_evidence[i] : 0);
				h.wait_evidence = evidence(i < wait_evidence.size() ? wait_evidence[i] : 0);
				v.chain.push_back(std::move(h));
			}
			out.push_back(std::move(v));
		}
	});
	auto c = acquire();
	try {
		c->Select(query);
	} catch (const std::exception& e) {
		throw Error(std::format("query chains: {}", e.what()));
	}
	c.done();
	return out;
}

std::vector<Event> Store::events(const EventQuery& q) {
	auto bounded = q;
	bounded.limit = limit_of(q.limit);
	std::vector<Event> out;
	visit_events(bounded, [&](Event e) { out.push_back(std::move(e)); });
	return out;
}

EvidenceLookup Store::lookup_evidence(const EvidenceKey& key) {
	if (key.tenant.empty() || key.job.empty() || key.host.empty() || !is_lower_hex(key.id, 64) || key.start_ns < 0)
		throw Error("invalid offcpu evidence key");
	const auto age = unix_nano(now()) / 1000000000 - key.start_ns / 1000000000;
	if (age >= static_cast<int64_t>(opts_.ttl_days) * 86400)
		return {EvidenceState::expired, {}};
	EventQuery query;
	query.filter.node = key.host;
	query.limit = 2;
	EvidenceLookup result{EvidenceState::missing, {}};
	read_events(
	        query,
	        [&](Event event) {
		        if (result.event)
			        result = {EvidenceState::conflict, {}};
		        else
			        result = {EvidenceState::available, std::move(event)};
	        },
	        &key);
	return result;
}

void Store::visit_events(const EventQuery& q, const EventVisitor& visit) {
	read_events(q, visit, nullptr);
}

void Store::read_events(const EventQuery& q, const EventVisitor& visit, const EvidenceKey* evidence_key) {
	auto w = build_where(q.filter, "start_time", "end_time");
	if (evidence_key) {
		w.conds.push_back("evidence_tenant = " + w.param("String", std::string(evidence_key->tenant)));
		w.conds.push_back("evidence_job = " + w.param("String", std::string(evidence_key->job)));
		w.conds.push_back("evidence_id = " + w.param("String", std::string(evidence_key->id)));
	}
	if (q.tid)
		w.conds.push_back("tid = " + w.param("UInt32", std::to_string(q.tid)));
	if (evidence_key || q.start_ns) {
		const auto start = evidence_key ? evidence_key->start_ns : q.start_ns;
		w.conds.push_back("start_time = fromUnixTimestamp64Nano(" + w.param("Int64", std::to_string(start)) +
		                  ", 'UTC')");
	}
	if (!q.trace_id.empty()) {
		w.conds.push_back("trace_id = " + w.param("String", q.trace_id));
	}
	if (!q.span_id.empty()) {
		w.conds.push_back("span_id = " + w.param("String", q.span_id));
	}
	if (q.min_duration > Duration(0)) {
		w.conds.push_back("duration_ns >= " + w.param("UInt64", std::to_string(q.min_duration.count())));
	}
	auto sql = std::format(
	        R"(SELECT {}toString(node), pid, tid, toString(comm), container_id, toString(pod), toString(namespace),
	toString(container), stack, CAST(chain_comm AS Array(String)), chain_pid, chain_wake_stack, chain_wait_stack,
	chain_wait_ns, chain_trace_id, chain_span_id, toUnixTimestamp64Nano(start_time), toUnixTimestamp64Nano(end_time),
	toString(reason), trace_id, span_id, gpu_stream, gpu_launches, chain_wake_evidence, chain_wait_evidence, pod_uid
FROM {} {} ORDER BY start_time)",
	        (evidence_key || q.start_ns) ? "DISTINCT " : "", events_, w.sql());
	if (q.limit > 0) {
		sql += std::format(" LIMIT {}", q.limit);
	}
	sql += query_settings();
	ch::Query query(sql);
	query.SetParams(w.params);
	query.OnData([&](const ch::Block& b) {
		for (size_t r = 0; r < b.GetRowCount(); r++) {
			Event e;
			e.node = string_at(b[0], r);
			e.pid = number_at<uint32_t>(b[1], r);
			e.tid = number_at<uint32_t>(b[2], r);
			e.comm = string_at(b[3], r);
			e.container_id = string_at(b[4], r);
			e.pod = string_at(b[5], r);
			e.ns = string_at(b[6], r);
			e.container = string_at(b[7], r);
			e.stack = strings_at(b[8], r);
			auto comms = strings_at(b[9], r);
			auto pids = numbers_at<uint32_t>(b[10], r);
			auto wake = nested_at(b[11], r);
			auto wait = nested_at(b[12], r);
			auto ns = numbers_at<uint64_t>(b[13], r);
			auto traces = strings_at(b[14], r);
			auto spans = strings_at(b[15], r);
			auto wake_evidence = numbers_at<uint8_t>(b[23], r);
			auto wait_evidence = numbers_at<uint8_t>(b[24], r);
			for (size_t i = 0; i < comms.size(); i++) {
				Hop h{comms[i],
				      i < pids.size() ? pids[i] : 0,
				      i < wake.size() ? wake[i] : std::vector<std::string>{},
				      i < wait.size() ? wait[i] : std::vector<std::string>{},
				      i < ns.size() ? ns[i] : 0,
				      i < traces.size() ? traces[i] : "",
				      i < spans.size() ? spans[i] : ""};
				h.wake_evidence = evidence(i < wake_evidence.size() ? wake_evidence[i] : 0);
				h.wait_evidence = evidence(i < wait_evidence.size() ? wait_evidence[i] : 0);
				e.chain.push_back(std::move(h));
			}
			e.start = from_unix_nano(number_at<int64_t>(b[16], r));
			e.end = from_unix_nano(number_at<int64_t>(b[17], r));
			e.reason = string_at(b[18], r);
			e.trace_id = string_at(b[19], r);
			e.span_id = string_at(b[20], r);
			e.gpu_stream = number_at<uint64_t>(b[21], r);
			e.gpu_launches = number_at<uint32_t>(b[22], r);
			e.pod_uid = string_at(b[25], r);
			visit(std::move(e));
		}
	});
	auto c = acquire();
	try {
		c->Select(query);
	} catch (const std::exception& e) {
		throw Error(std::format("query events: {}", e.what()));
	}
	c.done();
}

void Store::write_spans(std::string_view batch_id, const std::vector<TraceSpan>& spans) {
	if (spans.empty()) {
		return;
	}
	ch::Block block;
	auto bid = std::make_shared<ch::ColumnString>();
	auto tid = std::make_shared<ch::ColumnString>();
	auto sid = std::make_shared<ch::ColumnString>();
	auto pid = std::make_shared<ch::ColumnString>();
	auto svc = std::make_shared<LcString>();
	auto name = std::make_shared<LcString>();
	auto start = std::make_shared<ch::ColumnDateTime64>(9, "UTC");
	auto end = std::make_shared<ch::ColumnDateTime64>(9, "UTC");
	auto dur = std::make_shared<ch::ColumnUInt64>();
	auto attrs = std::make_shared<ch::ColumnMapT<LcString, ch::ColumnString>>(std::make_shared<LcString>(),
	                                                                          std::make_shared<ch::ColumnString>());
	const std::string token_id = batch_id.empty() ? "otlp-spans" : std::string(batch_id);
	for (const auto& sp : spans) {
		bid->Append(token_id);
		tid->Append(sp.trace_id);
		sid->Append(sp.span_id);
		pid->Append(sp.parent_id);
		svc->Append(sp.service);
		name->Append(sp.name);
		const int64_t s_ns = unix_nano(sp.start);
		const int64_t e_ns = std::max(s_ns, unix_nano(sp.end));
		start->Append(s_ns);
		end->Append(e_ns);
		dur->Append(static_cast<uint64_t>(e_ns - s_ns));
		attrs->Append(sp.attrs);
	}
	block.AppendColumn("batch_id", bid);
	block.AppendColumn("trace_id", tid);
	block.AppendColumn("span_id", sid);
	block.AppendColumn("parent_id", pid);
	block.AppendColumn("service", svc);
	block.AppendColumn("name", name);
	block.AppendColumn("start_time", start);
	block.AppendColumn("end_time", end);
	block.AppendColumn("duration_ns", dur);
	block.AppendColumn("attrs", attrs);

	std::string sql =
	        std::format("INSERT INTO {} ({}) SETTINGS insert_deduplicate = 1, insert_deduplication_token = {}",
	                    spans_, kSpanColumns, sql_string(token_id + ":spans"));
	if (!opts_.cluster.empty()) {
		sql += ", insert_distributed_sync = 1";
	}
	sql += " VALUES";
	auto c = acquire();
	try {
		c->BeginInsert(sql);
		c->SendInsertBlock(block);
		c->EndInsert();
	} catch (const std::exception& e) {
		throw Error(std::format("send {}: {}", spans_, e.what()));
	}
	c.done();
}

std::vector<TraceSpan> Store::trace_spans(std::string_view trace_id) {
	Where w;
	w.conds.push_back("trace_id = " + w.param("String", std::string(trace_id)));
	auto sql = std::format(
	        R"(SELECT trace_id, span_id, parent_id, toString(service), toString(name),
	toUnixTimestamp64Nano(start_time), toUnixTimestamp64Nano(end_time),
	CAST(mapKeys(attrs) AS Array(String)), mapValues(attrs)
FROM {} {} ORDER BY start_time, span_id LIMIT 10000)",
	        spans_, w.sql());
	sql += query_settings();

	std::vector<TraceSpan> out;
	std::map<std::string, size_t> seen;
	ch::Query query(sql);
	query.SetParams(w.params);
	query.OnData([&](const ch::Block& b) {
		for (size_t r = 0; r < b.GetRowCount(); r++) {
			TraceSpan sp;
			sp.trace_id = string_at(b[0], r);
			sp.span_id = string_at(b[1], r);
			if (seen.contains(sp.span_id)) {
				continue;
			}
			seen.emplace(sp.span_id, out.size());
			sp.parent_id = string_at(b[2], r);
			sp.service = string_at(b[3], r);
			sp.name = string_at(b[4], r);
			sp.start = from_unix_nano(number_at<int64_t>(b[5], r));
			sp.end = from_unix_nano(number_at<int64_t>(b[6], r));
			auto keys = strings_at(b[7], r);
			auto vals = strings_at(b[8], r);
			for (size_t i = 0; i < keys.size() && i < vals.size(); ++i) {
				sp.attrs[std::move(keys[i])] = std::move(vals[i]);
			}
			out.push_back(std::move(sp));
		}
	});
	auto c = acquire();
	try {
		c->Select(query);
	} catch (const std::exception& e) {
		throw Error(std::format("query trace spans: {}", e.what()));
	}
	c.done();
	return out;
}

std::vector<TraceRecord> Store::search_traces(const TraceSearch& q) {
	Where w;
	if (!is_zero(q.from)) {
		w.conds.push_back(std::format("end_time >= fromUnixTimestamp64Nano({}, 'UTC')",
		                              w.param("Int64", std::to_string(unix_nano(q.from)))));
	}
	if (!is_zero(q.to)) {
		w.conds.push_back(std::format("start_time <= fromUnixTimestamp64Nano({}, 'UTC')",
		                              w.param("Int64", std::to_string(unix_nano(q.to)))));
	}
	std::vector<std::string> having;
	if (!q.service.empty()) {
		having.push_back(std::format("countIf(service = {}) > 0", w.param("String", q.service)));
	}
	if (!q.operation.empty()) {
		having.push_back(std::format("countIf(name = {}) > 0", w.param("String", q.operation)));
	}
	if (q.min_duration > Duration(0)) {
		having.push_back(
		        std::format("dur_ns >= {}", w.param("UInt64", std::to_string(q.min_duration.count()))));
	}
	if (q.max_duration > Duration(0)) {
		having.push_back(
		        std::format("dur_ns <= {}", w.param("UInt64", std::to_string(q.max_duration.count()))));
	}
	std::string having_sql;
	for (size_t i = 0; i < having.size(); ++i) {
		having_sql += (i == 0 ? " HAVING " : " AND ") + having[i];
	}
	const int lim = std::clamp(q.limit > 0 ? q.limit : 20, 1, 1000);
	auto sql = std::format(
	        R"(SELECT trace_id,
	argMin(toString(service), tuple(parent_id != '', start_time)) AS root_svc,
	argMin(toString(name), tuple(parent_id != '', start_time)) AS root_op,
	min(toUnixTimestamp64Nano(start_time)) AS min_start_ns,
	toUInt64(greatest(max(toUnixTimestamp64Nano(end_time)) - min(toUnixTimestamp64Nano(start_time)), 0)) AS dur_ns,
	toUInt32(uniqExact(span_id)) AS spans_n
FROM {} {}
GROUP BY trace_id{}
ORDER BY min_start_ns DESC, trace_id ASC
LIMIT {})",
	        spans_, w.sql(), having_sql, lim);
	sql += query_settings();

	std::vector<TraceRecord> out;
	ch::Query query(sql);
	query.SetParams(w.params);
	query.OnData([&](const ch::Block& b) {
		for (size_t r = 0; r < b.GetRowCount(); r++) {
			TraceRecord rec;
			rec.trace_id = string_at(b[0], r);
			rec.root_service = string_at(b[1], r);
			rec.root_name = string_at(b[2], r);
			rec.start = from_unix_nano(number_at<int64_t>(b[3], r));
			rec.duration_ns = number_at<uint64_t>(b[4], r);
			rec.span_count = number_at<uint32_t>(b[5], r);
			out.push_back(std::move(rec));
		}
	});
	auto c = acquire();
	try {
		c->Select(query);
	} catch (const std::exception& e) {
		throw Error(std::format("search traces: {}", e.what()));
	}
	c.done();
	return out;
}

void Store::ping(Duration timeout) {
	{
		std::lock_guard lock(mu_);
		if (closed_) {
			throw Error("clickhouse: store closed");
		}
	}
	if (timeout <= Duration(0)) {
		timeout = opts_.query_timeout;
	}
	auto client = connect(timeout, timeout);
	client->Ping();
}

void Store::close() {
	std::vector<std::unique_ptr<ch::Client>> idle;
	{
		std::lock_guard lock(mu_);
		closed_ = true;
		idle.swap(idle_);
		open_ -= static_cast<int>(idle.size());
	}
	cv_.notify_all();
}

}  // namespace etrace::storage::clickhouse
