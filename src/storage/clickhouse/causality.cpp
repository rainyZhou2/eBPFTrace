#include "storage/clickhouse/detail.h"

#include "platform/digest.h"

namespace etrace::storage::clickhouse {
namespace {

using namespace detail;

constexpr auto kFactsTable = "causality_events_v1";
constexpr auto kDiagnosesTable = "causality_diagnoses_v1";
constexpr uint8_t kRequest = 1;
constexpr uint8_t kResult = 2;
constexpr uint8_t kCancellation = 3;
constexpr uint8_t kCheckpoint = 4;

template <class Column, class Value>
void append_scalar(ch::Block& block, const char* name, const Value& value) {
	auto column = std::make_shared<Column>();
	column->Append(value);
	block.AppendColumn(name, column);
}

template <class Message>
Message decode_message(const std::string& data) {
	Message out;
	if (!out.ParseFromString(data)) {
		throw Error("invalid persisted causality protobuf");
	}
	return out;
}

}  // namespace

using namespace detail;

std::string Store::qualified(std::string_view name) const {
	if (!opts_.causality_enabled) {
		throw Error("causality storage is disabled");
	}
	return quote_ident(opts_.database) + "." + quote_ident(std::string(name));
}

void Store::write_facts(std::string_view tenant, const causality::v1::FactBatch& batch) {
	auto table = qualified(kFactsTable);
	auto tenants = std::make_shared<ch::ColumnString>();
	auto jobs = std::make_shared<ch::ColumnString>();
	auto hosts = std::make_shared<ch::ColumnString>();
	auto sources = std::make_shared<ch::ColumnString>();
	auto sequences = std::make_shared<ch::ColumnUInt64>();
	auto times = std::make_shared<ch::ColumnInt64>();
	auto normalized = std::make_shared<ch::ColumnUInt8>();
	auto capability = std::make_shared<ch::ColumnUInt8>();
	auto data = std::make_shared<ch::ColumnString>();
	for (const auto& event : batch.events()) {
		tenants->Append(std::string(tenant));
		jobs->Append(event.job_id());
		hosts->Append(event.host_id());
		sources->Append(event.id().source_instance());
		sequences->Append(event.id().sequence());
		times->Append(event.stamp().normalized_ns());
		normalized->Append(event.stamp().has_normalized_ns());
		capability->Append(event.has_capabilities());
		data->Append(event.SerializeAsString());
	}
	ch::Block block;
	block.AppendColumn("tenant", tenants);
	block.AppendColumn("job", jobs);
	block.AppendColumn("host", hosts);
	block.AppendColumn("source", sources);
	block.AppendColumn("sequence", sequences);
	block.AppendColumn("event_time", times);
	block.AppendColumn("normalized", normalized);
	block.AppendColumn("capability", capability);
	block.AppendColumn("data", data);
	auto c = acquire();
	std::string sql = "INSERT INTO " + table +
	                  " (tenant, job, host, source, sequence, event_time, normalized, capability, data)"
	                  " SETTINGS insert_deduplicate = 1, insert_deduplication_token = " +
	                  sql_string(sha256_hex(std::to_string(tenant.size()) + ":" + std::string(tenant) +
	                                        batch.SerializeAsString()));
	if (!opts_.cluster.empty()) {
		sql += ", insert_distributed_sync = 1";
	}
	c->BeginInsert(sql + " VALUES");
	c->SendInsertBlock(block);
	c->EndInsert();
	c.done();
}

std::string Store::command_state(std::string_view tenant, std::string_view id, uint8_t kind) {
	Where w;
	ch::Query query(
	        std::format("SELECT data FROM {} WHERE tenant = {} AND id = {} AND kind = {} "
	                    "GROUP BY data LIMIT 2{}",
	                    qualified(kDiagnosesTable), w.param("String", std::string(tenant)),
	                    w.param("String", std::string(id)), kind, query_settings()));
	query.SetParams(w.params);
	std::vector<std::string> rows;
	query.OnData([&](const ch::Block& b) {
		for (size_t i = 0; i < b.GetRowCount(); ++i) {
			rows.push_back(string_at(b[0], i));
		}
	});
	auto c = acquire();
	c->Select(query);
	c.done();
	if (rows.size() > 1) {
		throw causality::RequestConflict();
	}
	return rows.empty() ? std::string{} : std::move(rows.front());
}

void Store::append_diagnosis(std::string_view tenant, std::string_view id, uint8_t kind, uint64_t revision,
                             int64_t cutoff, const std::string& data, const causality::v1::DiagnosisRequest* request,
                             std::string_view input_hash) {
	auto sql = "INSERT INTO " + qualified(kDiagnosesTable) +
	           " (tenant, id, job, begin_ns, end_ns, kind, revision, cutoff, input_hash, data)";
	if (!opts_.cluster.empty()) {
		sql += " SETTINGS insert_distributed_sync = 1";
	}
	ch::Block block;
	append_scalar<ch::ColumnString>(block, "tenant", std::string(tenant));
	append_scalar<ch::ColumnString>(block, "id", std::string(id));
	append_scalar<ch::ColumnString>(block, "job", request ? request->job_id() : std::string{});
	append_scalar<ch::ColumnInt64>(block, "begin_ns", request ? request->begin_ns() : int64_t{0});
	append_scalar<ch::ColumnInt64>(block, "end_ns", request ? request->end_ns() : int64_t{0});
	append_scalar<ch::ColumnUInt8>(block, "kind", kind);
	append_scalar<ch::ColumnUInt64>(block, "revision", revision);
	append_scalar<ch::ColumnInt64>(block, "cutoff", cutoff);
	append_scalar<ch::ColumnString>(block, "input_hash", std::string(input_hash));
	append_scalar<ch::ColumnString>(block, "data", data);
	auto c = acquire();
	c->BeginInsert(sql + " VALUES");
	c->SendInsertBlock(block);
	c->EndInsert();
	c.done();
}

void Store::submit(std::string_view tenant, std::string_view id, const causality::v1::DiagnosisRequest& request) {
	const auto data = request.SerializeAsString();
	const auto previous = command_state(tenant, id, kRequest);
	if (previous == data) {
		return;
	}
	if (!previous.empty()) {
		throw causality::RequestConflict();
	}
	append_diagnosis(tenant, id, kRequest, 0, 0, data, &request);
	if (command_state(tenant, id, kRequest) != data) {
		throw causality::RequestConflict();
	}
}

bool Store::cancel(std::string_view tenant, std::string_view id) {
	if (command_state(tenant, id, kRequest).empty()) {
		return false;
	}
	if (command_state(tenant, id, kCancellation).empty()) {
		append_diagnosis(tenant, id, kCancellation, 0, 0, "cancelled");
	}
	return true;
}

std::optional<causality::v1::Diagnosis> Store::diagnosis(std::string_view tenant, std::string_view id,
                                                         std::optional<uint64_t> revision) {
	auto request_data = command_state(tenant, id, kRequest);
	if (request_data.empty()) {
		return {};
	}
	auto request = decode_message<causality::v1::DiagnosisRequest>(request_data);
	causality::v1::Diagnosis result;
	result.set_tenant(std::string(tenant));
	result.set_job_id(request.job_id());
	*result.mutable_target() = request.target();
	result.mutable_coverage();
	result.set_clock_quality("unknown");
	if (!command_state(tenant, id, kCancellation).empty()) {
		result.set_status("CANCELLED");
		return result;
	}
	Where w;
	auto sql = std::format("SELECT data, revision FROM {} WHERE tenant = {} AND id = {} AND kind = 2",
	                       qualified(kDiagnosesTable), w.param("String", std::string(tenant)),
	                       w.param("String", std::string(id)));
	if (revision) {
		sql += std::format(" AND revision = {}", *revision);
	}
	ch::Query query(sql + " GROUP BY revision, data ORDER BY revision DESC, data ASC LIMIT 2" + query_settings());
	query.SetParams(w.params);
	bool found = false;
	query.OnData([&](const ch::Block& b) {
		for (size_t i = 0; i < b.GetRowCount(); ++i) {
			const auto row_revision = number_at<uint64_t>(b[1], i);
			if (found && row_revision == result.graph_revision()) {
				throw Error("conflicting published graph revision");
			}
			if (!found) {
				result = decode_message<causality::v1::Diagnosis>(string_at(b[0], i));
				found = true;
			}
		}
	});
	auto c = acquire();
	c->Select(query);
	c.done();
	if (!found && revision) {
		return {};
	}
	if (!found) {
		result.set_status("QUEUED");
	}
	return result;
}

std::vector<causality::v1::Event> Store::capabilities(std::string_view tenant, std::string_view node) {
	Where w;
	const auto t = w.param("String", std::string(tenant));
	const auto host = w.param("String", std::string(node));
	ch::Query query(
	        std::format("SELECT data FROM {} WHERE tenant = {} AND host = {} AND capability = 1 "
	                    "AND stored_at >= now() - INTERVAL 5 MINUTE GROUP BY data "
	                    "ORDER BY min(received_ns) DESC LIMIT 64{}",
	                    qualified(kFactsTable), t, host, query_settings()));
	query.SetParams(w.params);
	std::vector<causality::v1::Event> events;
	query.OnData([&](const ch::Block& b) {
		for (size_t i = 0; i < b.GetRowCount(); ++i) {
			events.push_back(decode_message<causality::v1::Event>(string_at(b[0], i)));
		}
	});
	auto c = acquire();
	c->Select(query);
	c.done();
	return events;
}

std::vector<causality::Job> Store::pending(std::string_view tenant, size_t limit) {
	Where w;
	const auto tenant_arg = w.param("String", std::string(tenant));
	const auto diagnostics = qualified(kDiagnosesTable);
	const auto facts = qualified(kFactsTable);
	const auto sql = std::format(
	        "WITH toUnixTimestamp64Nano(now64(9)) AS watermark "
	        "SELECT id, request, last_revision + 1, watermark, previous_hash FROM ("
	        " SELECT id, minIf(data, kind = 1) AS request, minIf(job, kind = 1) AS job_id,"
	        " minIf(begin_ns, kind = 1) AS window_start, minIf(end_ns, kind = 1) AS window_end,"
	        " maxIf(revision, kind = 2) AS last_revision, maxIf(cutoff, kind IN (2, 4)) AS previous_cutoff,"
	        " argMaxIf(input_hash, revision, kind = 2) AS previous_hash,"
	        " min(stored_at) AS submitted_at FROM {0} WHERE tenant = {1}"
	        " GROUP BY id HAVING uniqExactIf(data, kind = 1) = 1 AND countIf(kind = 3) = 0"
	        ") AS tasks LEFT JOIN ("
	        " SELECT job, max(received_ns) AS changed FROM {2} WHERE tenant = {1} AND stored_at >= now() - "
	        "INTERVAL 1 DAY"
	        " GROUP BY job"
	        ") AS changes ON tasks.job_id = changes.job"
	        " WHERE last_revision = 0 OR (window_end >= watermark - 86400000000000 AND "
	        " (changed > previous_cutoff OR watermark - previous_cutoff >= 60000000000))"
	        " ORDER BY (last_revision != 0), previous_cutoff, submitted_at, id LIMIT {3}{4}",
	        diagnostics, tenant_arg, facts, limit, query_settings());
	ch::Query query(sql);
	query.SetParams(w.params);
	std::vector<causality::Job> out;
	query.OnData([&](const ch::Block& b) {
		for (size_t i = 0; i < b.GetRowCount(); ++i) {
			out.push_back({string_at(b[0], i),
			               decode_message<causality::v1::DiagnosisRequest>(string_at(b[1], i)),
			               number_at<uint64_t>(b[2], i), number_at<int64_t>(b[3], i), string_at(b[4], i)});
		}
	});
	auto c = acquire();
	c->Select(query);
	c.done();
	return out;
}

causality::v1::WindowInput Store::load(std::string_view tenant, const causality::Job& job, size_t max_events,
                                       size_t max_bytes) {
	causality::v1::WindowInput input;
	input.set_tenant(std::string(tenant));
	input.set_job_id(job.request.job_id());
	input.set_begin_ns(job.request.begin_ns());
	input.set_end_ns(job.request.end_ns());
	input.set_revision(job.revision);
	*input.mutable_target() = job.request.target();
	Where w;
	ch::Query query(std::format(
	        "SELECT data FROM {} WHERE tenant = {} AND job = {} AND received_ns <= {} "
	        "AND ((normalized = 1 AND event_time >= {} AND event_time < {}) "
	        "OR (normalized = 0 AND received_ns >= {} AND received_ns - {} <= 60000000000)) "
	        "GROUP BY source, sequence, data ORDER BY source, sequence, data LIMIT {}{}",
	        qualified(kFactsTable), w.param("String", std::string(tenant)), w.param("String", job.request.job_id()),
	        job.input_cutoff, job.request.begin_ns(), job.request.end_ns(), job.request.begin_ns(),
	        job.request.end_ns(), max_events + 1, query_settings()));
	query.SetParams(w.params);
	size_t bytes = 0;
	bool exceeded = false;
	query.OnData([&](const ch::Block& b) {
		for (size_t i = 0; !exceeded && i < b.GetRowCount(); ++i) {
			auto row = string_at(b[0], i);
			if (row.size() > max_bytes - bytes || static_cast<size_t>(input.events_size()) >= max_events) {
				exceeded = true;
				break;
			}
			bytes += row.size();
			*input.add_events() = decode_message<causality::v1::Event>(row);
		}
	});
	auto c = acquire();
	c->Select(query);
	c.done();
	input.set_truncated(exceeded);
	return input;
}

void Store::publish(std::string_view tenant, const causality::Job& job, const causality::v1::Diagnosis& diagnosis,
                    std::string_view input_hash) {
	if (command_state(tenant, job.id, kRequest) != job.request.SerializeAsString() ||
	    !command_state(tenant, job.id, kCancellation).empty()) {
		return;
	}
	if (job.previous_input_hash == input_hash) {
		append_diagnosis(tenant, job.id, kCheckpoint, 0, job.input_cutoff, {});
	} else {
		append_diagnosis(tenant, job.id, kResult, job.revision, job.input_cutoff, diagnosis.SerializeAsString(),
		                 nullptr, input_hash);
	}
}

}  // namespace etrace::storage::clickhouse
