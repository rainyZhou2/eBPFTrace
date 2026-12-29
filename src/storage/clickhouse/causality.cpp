#include "storage/clickhouse/detail.h"

#include <algorithm>
#include <map>
#include <set>
#include "causality/solver_policy.h"
#include "core/causality/facts.h"
#include "platform/digest.h"
#include "platform/hex.h"
#include "storage/clickhouse/link_index.h"

namespace etrace::storage::clickhouse {
namespace {

using namespace detail;

constexpr auto kFactsTable = "causality_events_v1";
constexpr auto kDiagnosesTable = "causality_diagnoses_v1";
constexpr uint8_t kRequest = 1;
constexpr uint8_t kResult = 2;
constexpr uint8_t kCancellation = 3;
constexpr uint8_t kCheckpoint = 4;
constexpr uint8_t kRetry = 5;
constexpr uint8_t kFailure = 6;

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

std::string publication_manifest(std::string_view tenant, std::string_view id, uint64_t revision, int64_t cutoff,
                                 std::string_view fingerprint, const std::string& data) {
	auto report = decode_message<causality::v1::Diagnosis>(data);
	if (!report.has_manifest())
		return {};
	if (!is_lower_hex(fingerprint, 64) || report.snapshot_ref() != fingerprint || report.tenant() != tenant ||
	    report.graph_revision() != revision || report.manifest().cutoff_ns() != cutoff)
		throw causality::InvalidSnapshot();
	std::string index;
	for (const auto& edge : report.edges()) {
		auto encoded = edge.SerializeAsString();
		index.append(std::to_string(encoded.size())).append(":").append(encoded);
	}
	return std::format("v1/{}/{}/{}/{}/{}/{}/{}/{}", sha256_hex(tenant), sha256_hex(id), revision, cutoff,
	                   fingerprint, sha256_hex(data), sha256_hex(report.coverage().SerializeAsString()),
	                   sha256_hex(index));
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
	auto ends = std::make_shared<ch::ColumnInt64>();
	auto normalized = std::make_shared<ch::ColumnUInt8>();
	auto capability = std::make_shared<ch::ColumnUInt8>();
	auto links = std::make_shared<ch::ColumnString>();
	auto traces = std::make_shared<ch::ColumnString>();
	auto kinds = std::make_shared<ch::ColumnUInt8>();
	auto gap_start = std::make_shared<ch::ColumnInt64>();
	auto gap_end = std::make_shared<ch::ColumnInt64>();
	auto providers = std::make_shared<ch::ColumnString>();
	auto contracts = std::make_shared<ch::ColumnUInt32>();
	auto payload_kinds = std::make_shared<ch::ColumnString>();
	auto data = std::make_shared<ch::ColumnString>();
	for (const auto& event : batch.events()) {
		tenants->Append(std::string(tenant));
		jobs->Append(event.job_id());
		hosts->Append(event.host_id());
		sources->Append(event.id().source_instance());
		sequences->Append(event.id().sequence());
		if (event.has_topology_binding()) {
			times->Append(event.topology_binding().valid_from_ns());
			ends->Append(event.topology_binding().valid_until_ns());
		} else {
			times->Append(event.stamp().normalized_ns());
			const auto* finish = causality::end(event);
			ends->Append(finish && finish->has_normalized_ns() ? finish->normalized_ns()
			                                                   : event.stamp().normalized_ns());
		}
		normalized->Append(event.stamp().has_normalized_ns());
		capability->Append(event.has_capabilities());
		links->Append(index_keys(event));
		traces->Append(hex_encode(
		        std::span(reinterpret_cast<const uint8_t*>(event.trace_id().data()), event.trace_id().size())));
		gap_start->Append(event.gap().first_time_ns());
		gap_end->Append(event.gap().last_time_ns());
		kinds->Append(event.has_lifecycle() ? 1 : event.has_gap() ? 2 : 0);
		providers->Append(event.provider());
		const auto* field = event.payload_case() != causality::v1::Event::PAYLOAD_NOT_SET
		                            ? event.GetDescriptor()->FindFieldByNumber(event.payload_case())
		                            : nullptr;
		contracts->Append(event.contract_revision());
		payload_kinds->Append(field ? std::string(field->name()) : std::string{});
		data->Append(event.SerializeAsString());
	}
	ch::Block block;
	block.AppendColumn("tenant", tenants);
	block.AppendColumn("job", jobs);
	block.AppendColumn("host", hosts);
	block.AppendColumn("source", sources);
	block.AppendColumn("sequence", sequences);
	block.AppendColumn("event_time", times);
	block.AppendColumn("event_end", ends);
	block.AppendColumn("normalized", normalized);
	block.AppendColumn("capability", capability);
	block.AppendColumn("links", links);
	block.AppendColumn("trace_key", traces);
	block.AppendColumn("context_kind", kinds);
	block.AppendColumn("gap_start", gap_start);
	block.AppendColumn("gap_end", gap_end);
	block.AppendColumn("provider", providers);
	block.AppendColumn("payload_kind", payload_kinds);
	block.AppendColumn("contract_revision", contracts);
	block.AppendColumn("data", data);
	auto c = acquire();
	std::string sql =
	        "INSERT INTO " + table +
	        " (tenant, job, host, source, sequence, event_time, event_end, normalized, capability, links, "
	        "trace_key, context_kind, gap_start, gap_end, provider, payload_kind, contract_revision, data)"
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
	           " (tenant, id, job, begin_ns, end_ns, kind, revision, cutoff, input_hash, parent, data, "
	           "publication, submitted_ns, publication_version)";
	if (kind == kRequest || kind == kRetry || kind == kFailure) {
		auto key = std::format("{}:{}:{}:{}:{}", tenant.size(), tenant, id, kind, revision);
		if (kind == kRetry)
			key += std::string(input_hash);
		sql += " SETTINGS insert_deduplicate=1, insert_deduplication_token=" + sql_string(sha256_hex(key));
		if (!opts_.cluster.empty())
			sql += ", insert_distributed_sync=1";
	} else if (!opts_.cluster.empty())
		sql += " SETTINGS insert_distributed_sync=1";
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
	append_scalar<ch::ColumnString>(block, "parent", request ? request->parent_id() : std::string{});
	const auto manifest =
	        kind == kResult ? publication_manifest(tenant, id, revision, cutoff, input_hash, data) : std::string{};
	append_scalar<ch::ColumnString>(block, "data", data);
	append_scalar<ch::ColumnString>(block, "publication", manifest);
	append_scalar<ch::ColumnInt64>(block, "submitted_ns", kind == kRequest ? unix_nano(now()) : int64_t{0});
	append_scalar<ch::ColumnUInt8>(block, "publication_version", manifest.empty() ? 0 : 1);
	auto c = acquire();
	c->BeginInsert(sql + " VALUES");
	c->SendInsertBlock(block);
	c->EndInsert();
	c.done();
}

causality::v1::PlanAssignment Store::probe_plan(std::string_view tenant, const causality::v1::PlanRequest& request) {
	Where w;
	const auto owner = w.param("String", std::string(tenant));
	const auto job = w.param("String", request.job_id());
	const auto table = qualified(kDiagnosesTable);
	// Age comes from the original result commit. Polling must never extend a diagnostic.
	ch::Query query(std::format(
	        "SELECT id, argMax(data,revision), max(revision), toInt64(toUnixTimestamp(argMax(stored_at,revision))) "
	        "FROM {0} WHERE tenant={1} AND kind=2 AND stored_at >= now() - INTERVAL 5 MINUTE "
	        "AND id GLOBAL IN (SELECT id FROM {0} WHERE tenant={1} GROUP BY id HAVING countIf(kind=3)=0 "
	        "AND minIf(job,kind=1)={2}) GROUP BY id ORDER BY max(stored_at) DESC, id LIMIT 32{3}",
	        table, owner, job, query_settings()));
	query.SetParams(w.params);
	causality::v1::PlanAssignment out;
	std::string selected_bytes;
	query.OnData([&](const ch::Block& b) {
		for (size_t i = 0; i < b.GetRowCount() && !out.has_plan(); ++i) {
			const auto report = decode_message<causality::v1::Diagnosis>(string_at(b[1], i));
			const auto* selected = &report.suggested_probe_plan();
			for (const auto& entry : report.probe_plans())
				if (entry.host() == request.host_id()) {
					selected = &entry;
					break;
				}
			const auto& plan = *selected;
			if (report.round() >= 3)
				continue;
			if (report.job_id() != request.job_id() || plan.host() != request.host_id() ||
			    !plan.ttl_seconds() || plan.ttl_seconds() > 300 || plan.sources().empty())
				continue;
			const auto expiry = (number_at<int64_t>(b[3], i) + plan.ttl_seconds()) * 1000000000LL;
			if (expiry <= unix_nano(now()))
				continue;
			selected_bytes = string_at(b[1], i);
			out.set_diagnosis_id(string_at(b[0], i));
			out.set_revision(number_at<uint64_t>(b[2], i));
			out.set_round(report.round());
			out.set_expires_ns(expiry);
			out.set_issued_ns(number_at<int64_t>(b[3], i) * 1000000000LL);
			std::vector<const causality::v1::ProbePlan*> priorities;
			for (const auto& other : report.probe_plans())
				if (other.provider() == "etrace-linux" && !other.sources().empty())
					priorities.push_back(&other);
			std::ranges::stable_sort(priorities, {}, [](const auto* entry) {
				const auto& role = entry->host_role();
				return role == "late_member"         ? 0
				       : role == "healthy_control"   ? 1
				       : role == "critical_resource" ? 2
				                                     : 3;
			});
			for (const auto* other : priorities)
				out.add_priority_hosts(other->host());
			*out.mutable_plan() = plan;
		}
	});
	{
		auto c = acquire();
		c->Select(query);
		c.done();
	}
	if (out.has_plan()) {
		const auto published = diagnosis(tenant, out.diagnosis_id(), out.revision());
		if (!published || published->SerializeAsString() != selected_bytes)
			throw causality::InvalidSnapshot();
		auto raw = command_state(tenant, out.diagnosis_id(), kRequest);
		if (raw.empty())
			return {};
		auto deadline = decode_message<causality::v1::DiagnosisRequest>(raw).trigger_deadline_ns();
		if (deadline)
			out.set_expires_ns(std::min(deadline, out.expires_ns()));
		if (out.expires_ns() <= unix_nano(now()))
			return {};
	}
	if (!request.feedback_profile().empty() || !request.active_capture_ref().empty()) {
		// One result per immutable child ID. Skipping oversized results never creates a success.
		ch::Query history(std::format(
		        "SELECT minIf(data,kind=1),argMaxIf(if(length(data)<=131072,data,''),revision,kind=2), id, "
		        "maxIf(revision,kind=2) "
		        "FROM {0} WHERE tenant={1} AND stored_at >= now() - INTERVAL 1 DAY "
		        "AND id GLOBAL IN (SELECT id FROM {0} WHERE tenant={1} AND job={2} AND kind=1 "
		        "AND parent!='' AND stored_at >= now() - INTERVAL 1 DAY ORDER BY stored_at DESC,id LIMIT 256) "
		        "GROUP BY id HAVING countIf(kind=3)=0 AND countIf(kind=1)>0 AND countIf(kind=2)>0 "
		        "ORDER BY max(stored_at) DESC,id LIMIT 256{3}",
		        table, owner, job, query_settings()));
		history.SetParams(w.params);
		std::map<std::tuple<std::string, std::string, std::string>, causality::v1::ProbeTrial> trials;
		const auto current = unix_nano(now());
		struct Candidate {
			std::string id;
			uint64_t revision;
			causality::v1::DiagnosisRequest cmd;
			std::string bytes;
		};
		std::vector<Candidate> candidates;
		history.OnData([&](const ch::Block& block) {
			for (size_t i = 0; i < block.GetRowCount(); ++i) {
				auto raw = string_at(block[1], i);
				if (raw.empty())
					continue;
				auto cmd = decode_message<causality::v1::DiagnosisRequest>(string_at(block[0], i));
				auto result = decode_message<causality::v1::Diagnosis>(raw);
				if (cmd.capture_ref().empty() || cmd.capture_ref() != result.capture_ref() ||
				    cmd.job_id() != request.job_id() || result.job_id() != request.job_id() ||
				    cmd.parent_revision() != result.parent_revision() ||
				    cmd.parent_id() != result.parent_id() || !cmd.round() ||
				    !cmd.trigger_deadline_ns() || result.truncated() ||
				    (result.status() != "COMPLETE" && result.status() != "PARTIAL"))
					continue;
				const bool active = !request.active_capture_ref().empty() &&
				                    cmd.capture_ref() == request.active_capture_ref();
				if (!active && (candidates.size() >= 8 || current < cmd.trigger_deadline_ns() ||
				                request.feedback_profile().empty() ||
				                std::ranges::none_of(
				                        cmd.trials(),
				                        [&](const auto& trial) {
					                        return trial.profile() == request.feedback_profile() &&
					                               trial.host() == request.host_id();
				                        })))
					continue;
				candidates.push_back({string_at(block[2], i), number_at<uint64_t>(block[3], i),
				                      std::move(cmd), std::move(raw)});
			}
		});
		{
			auto c = acquire();
			c->Select(history);
			c.done();
		}
		for (const auto& [id, rev, cmd, data] : candidates) {
			auto verified = diagnosis(tenant, id, rev);
			if (!verified || verified->SerializeAsString() != data)
				throw causality::InvalidSnapshot();
			const auto& result = *verified;
			if (cmd.capture_ref() == request.active_capture_ref())
				out.set_closed_gaps(result.closed_gaps());
			if (request.feedback_profile().empty() || current < cmd.trigger_deadline_ns())
				continue;
			for (const auto& trial : cmd.trials()) {
				if (trial.profile() != request.feedback_profile() ||
				    trial.host() != request.host_id() || trial.gap().empty())
					continue;
				auto [it, inserted] = trials.try_emplace(
				        std::tuple{trial.source(), trial.version(), trial.gap()}, trial);
				auto& total = it->second;
				if (inserted) {
					total.clear_attempts();
					total.clear_resolved();
				}
				total.set_attempts(total.attempts() + 1);
				if (std::ranges::any_of(result.resolved_trials(), [&](const auto& witness) {
					    return witness.host() == trial.host() && witness.has_evidence() &&
					           witness.has_dependent() && witness.version() == trial.version() &&
					           witness.source() == trial.source() && witness.gap() == trial.gap() &&
					           witness.profile() == trial.profile();
				    }))
					total.set_resolved(total.resolved() + 1);
			}
		}
		out.set_feedback_profile(request.feedback_profile());
		for (auto& entry : trials)
			*out.add_feedback() = std::move(entry.second);
	}
	return out;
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
	append_diagnosis(tenant, id, kRequest, 0, request.impact().input_cutoff_ns(), data, &request);
	if (command_state(tenant, id, kRequest) != data) {
		throw causality::RequestConflict();
	}
}

bool Store::cancelled(std::string_view tenant, std::string_view id) {
	return !command_state(tenant, id, kCancellation).empty();
}
bool Store::cancel(std::string_view tenant, std::string_view id) {
	if (command_state(tenant, id, kRequest).empty()) {
		return false;
	}
	std::set<std::string> frontier{std::string(id)};
	for (int round = 0; round <= 3 && !frontier.empty(); ++round) {
		std::set<std::string> next;
		for (const auto& current : frontier) {
			if (!cancelled(tenant, current))
				append_diagnosis(tenant, current, kCancellation, 0, 0, "cancelled");
			if (round < 3)
				for (auto& child : followups(tenant, current))
					next.insert(child.id);
		}
		frontier = std::move(next);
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
	result.set_parent_id(request.parent_id());
	result.set_round(request.round());
	*result.mutable_target() = request.target();
	result.mutable_coverage();
	result.set_clock_quality("unknown");
	if (!revision && cancelled(tenant, id)) {
		result.set_status("CANCELLED");
		return result;
	}
	Where w;
	auto sql = std::format(
	        "SELECT data, revision, cutoff, input_hash, publication, publication_version FROM {} WHERE tenant = {} "
	        "AND id = {} AND kind "
	        "= 2",
	        qualified(kDiagnosesTable), w.param("String", std::string(tenant)), w.param("String", std::string(id)));
	if (revision) {
		sql += std::format(" AND revision = {}", *revision);
	}
	ch::Query query(sql +
	                " GROUP BY revision, data, cutoff, input_hash, publication, publication_version ORDER BY "
	                "revision DESC, data ASC LIMIT 2" +
	                query_settings());
	query.SetParams(w.params);
	bool found = false;
	bool sealed = false;
	query.OnData([&](const ch::Block& b) {
		for (size_t i = 0; i < b.GetRowCount(); ++i) {
			const auto row_revision = number_at<uint64_t>(b[1], i);
			if (found && row_revision == result.graph_revision()) {
				throw Error("conflicting published graph revision");
			}
			if (!found) {
				const auto data = string_at(b[0], i);
				const auto manifest = string_at(b[4], i);
				sealed = !manifest.empty();
				if (number_at<uint8_t>(b[5], i) != static_cast<uint8_t>(sealed))
					throw causality::InvalidSnapshot();
				if (!manifest.empty() && manifest != publication_manifest(tenant, id, row_revision,
				                                                          number_at<int64_t>(b[2], i),
				                                                          string_at(b[3], i), data))
					throw causality::InvalidSnapshot();
				result = decode_message<causality::v1::Diagnosis>(data);
				found = true;
			}
		}
	});
	{
		auto c = acquire();
		c->Select(query);
		c.done();
	}
	if (sealed)
		verify_publication(tenant, id, result, true);
	if (!found) {
		result.set_status("QUEUED");
		Where state;
		auto filter = revision ? std::format(" AND revision={}", *revision) : std::string{};
		ch::Query progress(
		        std::format("SELECT data FROM {} WHERE tenant={} AND id={} AND kind IN (5,6){} ORDER BY "
		                    "revision DESC, kind DESC, toUInt32OrZero(input_hash) DESC, stored_at DESC, cutoff "
		                    "DESC LIMIT 1{}",
		                    qualified(kDiagnosesTable), state.param("String", std::string(tenant)),
		                    state.param("String", std::string(id)), filter, query_settings()));
		progress.SetParams(state.params);
		progress.OnData([&](const ch::Block& b) {
			if (b.GetRowCount())
				result = decode_message<causality::v1::Diagnosis>(string_at(b[0], 0));
		});
		auto c = acquire();
		c->Select(progress);
		c.done();
		if (revision && result.status() == "QUEUED")
			return {};
	}
	return result;
}

std::optional<causality::v1::WindowInput> Store::snapshot(std::string_view tenant, std::string_view id,
                                                          uint64_t revision, size_t max_events, size_t max_bytes) {
	if (revision == 0) {
		return std::nullopt;
	}
	const auto request_data = command_state(tenant, id, kRequest);
	if (request_data.empty()) {
		return std::nullopt;
	}
	Where w;
	ch::Query query(
	        std::format("SELECT cutoff, input_hash FROM {} WHERE tenant = {} AND id = {} AND kind = {} AND "
	                    "revision = {} LIMIT 1{}",
	                    qualified(kDiagnosesTable), w.param("String", std::string(tenant)),
	                    w.param("String", std::string(id)), kResult, revision, query_settings()));
	query.SetParams(w.params);
	std::optional<int64_t> cutoff;
	std::string fingerprint;
	query.OnData([&](const ch::Block& b) {
		if (b.GetRowCount() > 0) {
			cutoff = number_at<int64_t>(b[0], 0);
			fingerprint = string_at(b[1], 0);
		}
	});
	{
		auto c = acquire();
		c->Select(query);
		c.done();
	}
	if (!cutoff) {
		return std::nullopt;
	}
	auto published = diagnosis(tenant, id, revision);
	if (!published || published->graph_revision() != revision)
		return {};
	auto request = decode_message<causality::v1::DiagnosisRequest>(request_data);
	std::vector<causality::Artifact> immutable;
	try {
		immutable = artifacts(tenant, id, revision, *cutoff, causality::ArtifactKind::input, 2);
	} catch (const causality::SnapshotRetentionExceeded&) {
		return {};
	}
	if (!immutable.empty()) {
		for (auto& item : immutable) {
			if (item.digest != fingerprint)
				continue;
			auto input = decode_message<causality::v1::WindowInput>(item.data);
			size_t bytes = 0;
			for (auto& e : input.events())
				bytes += e.ByteSizeLong();
			for (auto& e : input.lifecycle_context())
				bytes += e.ByteSizeLong();
			for (auto& e : input.sequence_context())
				bytes += e.ByteSizeLong();
			if (bytes > max_bytes || input.truncated() || input.tenant() != tenant ||
			    input.job_id() != request.job_id() || input.begin_ns() != request.begin_ns() ||
			    input.end_ns() != request.end_ns() ||
			    static_cast<size_t>(input.events_size()) + input.lifecycle_context_size() +
			                    input.sequence_context_size() >
			            max_events ||
			    item.data.size() > max_bytes + 65536 ||
			    input.target().SerializeAsString() != request.target().SerializeAsString())
				return {};
			input.set_revision(revision);
			return input;
		}
		return {};
	}
	return std::nullopt;
}

std::vector<causality::v1::Event> Store::capabilities(std::string_view tenant, std::string_view node,
                                                      std::string_view job) {
	Where w;
	const auto t = w.param("String", std::string(tenant));
	const auto host = w.param("String", std::string(node));
	const auto scope = job.empty() ? std::string{} : " AND job=" + w.param("String", std::string(job));
	ch::Query query(std::format(
	        "SELECT data FROM {} WHERE tenant = {} AND host = {}{} AND capability = 1 "
	        "AND stored_at >= now() - INTERVAL 5 MINUTE GROUP BY data "
	        "ORDER BY min(received_ns) DESC, data LIMIT {}{}",
	        qualified(kFactsTable), t, host, scope, causality::kCapabilityHistoryLimit, query_settings()));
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

int64_t Store::snapshot_expiration(int64_t cutoff) const {
	const int64_t lifetime = static_cast<int64_t>(opts_.diagnosis_ttl_days) * 86400000000000LL;
	return cutoff > 0 && cutoff <= INT64_MAX - lifetime ? cutoff + lifetime : 0;
}

std::vector<causality::Job> Store::pending(std::string_view tenant, size_t limit) {
	Where w;
	const auto tenant_arg = w.param("String", std::string(tenant));
	std::string scope;
	for (const auto& job : opts_.worker_jobs) {
		scope += scope.empty() ? " AND job_id IN (" : ",";
		scope += w.param("String", job);
	}
	if (!scope.empty())
		scope += ")";
	const auto diagnostics = qualified(kDiagnosesTable);
	const auto facts = qualified(kFactsTable);
	std::string live_filter, pinned_filter;
	if (!opts_.worker_payloads.empty()) {
		std::string supported;
		for (const auto& name : opts_.worker_payloads) {
			if (!supported.empty())
				supported += ",";
			supported += sql_string(name);
		}
		live_filter = " OR payload_kind NOT IN (" + supported + ")";
		pinned_filter = " OR reader_payloads='' OR arrayExists(x -> x NOT IN (" + supported +
		                "),splitByChar(',',reader_payloads))";
	}
	const auto sql = std::format(
	        "WITH toUnixTimestamp64Nano(now64(9)) AS watermark, "
	        "selected AS (SELECT req.id AS task_id,req.job AS task_job,req.begin_ns AS start_ns,"
	        "if(req.cutoff>0,req.cutoff,watermark) AS until_ns, ev.source AS stream,ev.sequence AS seq,"
	        "ev.links AS refs,ev.payload_kind AS payload,ev.contract_revision AS contract "
	        "FROM (SELECT id,job,begin_ns,end_ns,cutoff FROM {0} WHERE tenant={1} AND kind=1) AS req "
	        "GLOBAL INNER JOIN (SELECT job,received_ns,event_time,event_end,normalized,context_kind,gap_start,"
	        "gap_end,source,sequence,links,payload_kind,contract_revision FROM {2} WHERE tenant={1}) AS ev "
	        "ON req.job=ev.job WHERE ev.received_ns<=if(req.cutoff>0,req.cutoff,watermark) AND ("
	        "(ev.normalized=1 AND ev.event_time<req.end_ns AND (ev.event_time>=req.begin_ns OR "
	        "ev.event_end>req.begin_ns)) "
	        "OR (ev.normalized=0 AND ev.received_ns>=req.begin_ns AND ev.received_ns-req.end_ns<=60000000000) "
	        "OR (ev.context_kind=2 AND ev.gap_start>0 AND ev.gap_start<req.end_ns AND ev.gap_end>=req.begin_ns))) "

	        "SELECT id, request, last_revision + 1, if(fixed_cutoff>0,fixed_cutoff,watermark), previous_hash, "
	        "if(retried_revision>last_revision,attempts,toUInt32(0)),"
	        "min(if(last_revision=0,toInt64(toUnixTimestamp(submitted_at))*1000000000,previous_cutoff)) OVER "
	        "(),previous_snapshot_cutoff, "
	        "if(retried_revision>last_revision,watermark-retry_at,"
	        "if(last_revision=0,if(submitted>0,watermark-submitted,toInt64(-1)),greatest(toInt64(0),watermark-if("
	        "changed>previous_cutoff,least(changed,previous_cutoff+60000000000),previous_cutoff+60000000000)))) "
	        "FROM ("
	        " SELECT id, minIf(data, kind = 1) AS request, minIf(job, kind = 1) AS job_id,"
	        " maxIf(cutoff,kind=1) AS fixed_cutoff, minIf(begin_ns, kind = 1) AS window_start, minIf(end_ns, kind "
	        "= 1) AS window_end,"
	        " maxIf(revision, kind = 2) AS last_revision, maxIf(cutoff, kind IN (2, 4)) AS previous_cutoff,"
	        " argMaxIf(input_hash, revision, kind = 2) AS previous_hash,argMaxIf(cutoff,revision,kind=2) AS "
	        "previous_snapshot_cutoff,"
	        " maxIf(cutoff,kind=5) AS retry_at,maxIf(revision,kind=5) AS retried_revision,"
	        " argMaxIf(toUInt32OrZero(input_hash),tuple(revision,toUInt32OrZero(input_hash)),kind=5) AS attempts,"
	        " minIf(submitted_ns,kind=1) AS submitted, min(stored_at) AS submitted_at FROM {0} WHERE tenant = {1}"
	        " GROUP BY id HAVING uniqExactIf(data, kind = 1) = 1 AND countIf(kind=3) = 0"
	        " AND maxIf(revision,kind=6)<=last_revision{6}"
	        ") AS tasks GLOBAL LEFT JOIN ("
	        " SELECT job, max(received_ns) AS changed FROM {2} WHERE "
	        "tenant = {1} AND stored_at >= now() - "
	        "INTERVAL 1 DAY"
	        " GROUP BY job"
	        ") AS changes ON tasks.job_id = changes.job GLOBAL LEFT JOIN ("
	        "SELECT id AS pinned_id, revision AS pinned_revision, max(reader_contract) AS reader, "
	        "countIf((solver_model!='' AND solver_model!={9}) OR (solver_rules!='' AND solver_rules!={10}){12}) AS "
	        "incompatible "
	        "FROM {8} WHERE tenant={1} AND kind=1 GROUP BY id, revision"
	        ") AS pinned ON tasks.id=pinned.pinned_id AND (tasks.last_revision+1)=pinned.pinned_revision "
	        " WHERE reader<={7} AND incompatible=0 AND (pinned_revision>0 OR tasks.id GLOBAL NOT IN ("
	        "SELECT DISTINCT task_id FROM (SELECT task_id,payload AS payload_kind,contract AS contract_revision "
	        "FROM selected) WHERE contract_revision>{7}{11} UNION DISTINCT "
	        "SELECT s.task_id FROM selected AS s GLOBAL INNER JOIN "
	        "(SELECT job,received_ns,event_time,normalized,context_kind,payload_kind,source,sequence,links "
	        "FROM {2} WHERE tenant={1} AND (contract_revision>{7}{11})) AS f ON s.task_job=f.job "
	        "WHERE f.received_ns<=s.until_ns GROUP BY s.task_id,f.source,f.sequence,f.links,f.context_kind,"
	        "f.event_time,f.normalized,f.payload_kind,s.start_ns HAVING "
	        "((f.payload_kind='group_membership' OR (f.context_kind=1 AND f.normalized=1 AND "
	        "f.event_time>=greatest(toInt64(0),s.start_ns-86400000000000) AND f.event_time<s.start_ns)) AND "
	        "max(toUInt8(f.links!='' AND s.refs!='' AND "
	        "hasAny(splitByChar(',',f.links),splitByChar(',',s.refs))))=1) "
	        "OR (f.normalized=1 AND countIf(s.stream=f.source AND s.seq<f.sequence)>0 AND "
	        "countIf(s.stream=f.source AND s.seq>f.sequence)>0))) "
	        "AND (retried_revision<=last_revision OR retry_at<=watermark) AND "
	        "(last_revision = 0 OR "
	        "(fixed_cutoff=0 AND window_end "
	        ">= watermark - 86400000000000 AND "
	        " (changed > previous_cutoff OR watermark - previous_cutoff >= 60000000000)))"
	        " ORDER BY (last_revision != 0), previous_cutoff, submitted_at, id LIMIT {5} BY job_id LIMIT {3}{4}",
	        diagnostics, tenant_arg, facts, limit, query_settings(), std::max<size_t>(1, limit / 2), scope,
	        opts_.worker_contract_revision, qualified("causality_artifacts_v1"),
	        sql_string(causality::kSolverAlgorithm), sql_string(causality::kExecutionRules), live_filter,
	        pinned_filter);
	ch::Query query(sql);
	query.SetParams(w.params);
	std::vector<causality::Job> out;
	query.OnData([&](const ch::Block& b) {
		for (size_t i = 0; i < b.GetRowCount(); ++i) {
			out.push_back({string_at(b[0], i),
			               decode_message<causality::v1::DiagnosisRequest>(string_at(b[1], i)),
			               number_at<uint64_t>(b[2], i),
			               number_at<int64_t>(b[3], i),
			               string_at(b[4], i),
			               number_at<uint32_t>(b[5], i),
			               {},
			               number_at<int64_t>(b[6], i),
			               number_at<int64_t>(b[7], i),
			               number_at<int64_t>(b[8], i)});
		}
	});
	auto c = acquire();
	c->Select(query);
	c.done();
	return out;
}

void Store::publish(std::string_view tenant, const causality::Job& job, const causality::v1::Diagnosis& diagnosis,
                    std::string_view input_hash) {
	const auto request = command_state(tenant, job.id, kRequest);
	if (request.empty())
		throw Error("publication request not visible");
	if (request != job.request.SerializeAsString())
		throw causality::RequestConflict();
	if (!command_state(tenant, job.id, kCancellation).empty()) {
		return;
	}
	const auto latest = this->diagnosis(tenant, job.id, {});
	if (!latest)
		throw Error("publication request not visible");
	if (latest->status() == "CANCELLED")
		return;
	if (latest->graph_revision() >= job.revision) {
		if (latest->graph_revision() == job.revision &&
		    latest->SerializeAsString() == diagnosis.SerializeAsString())
			return;
		throw causality::RequestConflict();
	}
	if (latest->graph_revision() + 1 != job.revision)
		throw Error("previous publication not visible");
	if (job.previous_input_hash == input_hash) {
		append_diagnosis(tenant, job.id, kCheckpoint, 0, job.input_cutoff, {});
	} else {
		if (diagnosis.graph_revision() != job.revision || diagnosis.tenant() != tenant ||
		    diagnosis.job_id() != job.request.job_id() || diagnosis.parent_id() != job.request.parent_id() ||
		    diagnosis.round() != job.request.round() ||
		    diagnosis.target().SerializeAsString() != job.request.target().SerializeAsString())
			throw causality::RequestConflict();

		if (diagnosis.has_manifest()) {
			auto rows = artifacts(tenant, job.id, job.revision, job.input_cutoff,
			                      causality::ArtifactKind::input, 2);
			if (rows.size() != 1 || rows.front().digest != input_hash)
				throw Error("publication input not visible or conflicting");
			auto input = decode_message<causality::v1::WindowInput>(rows.front().data);
			if (!input.has_manifest() ||
			    input.manifest().SerializeAsString() != diagnosis.manifest().SerializeAsString() ||
			    input.tenant() != tenant || input.job_id() != job.request.job_id())
				throw causality::InvalidSnapshot();
		}
		auto cov_table = qualified("causality_coverage_v1");
		ch::Block cov_block;
		append_scalar<ch::ColumnString>(cov_block, "tenant", std::string(tenant));
		append_scalar<ch::ColumnString>(cov_block, "diagnosis_id", job.id);
		append_scalar<ch::ColumnUInt64>(cov_block, "revision", job.revision);
		append_scalar<ch::ColumnUInt32>(cov_block, "accepted_events", diagnosis.coverage().accepted_events());
		append_scalar<ch::ColumnUInt32>(cov_block, "duplicate_events", diagnosis.coverage().duplicate_events());
		append_scalar<ch::ColumnUInt32>(cov_block, "conflicting_ids", diagnosis.coverage().conflicting_ids());
		append_scalar<ch::ColumnUInt32>(cov_block, "sources_with_gaps",
		                                diagnosis.coverage().sources_with_gaps());
		append_scalar<ch::ColumnUInt32>(cov_block, "rejected_events", diagnosis.coverage().rejected_events());
		append_scalar<ch::ColumnString>(cov_block, "clock_quality", diagnosis.clock_quality());
		const auto token =
		        sql_string(sha256_hex(std::to_string(tenant.size()) + ":" + std::string(tenant) + ":" + job.id +
		                              ":" + std::to_string(job.revision) + ":" + std::string(input_hash)));
		const auto settings = " SETTINGS insert_deduplicate = 1, insert_deduplication_token = " + token +
		                      (opts_.cluster.empty() ? "" : ", insert_distributed_sync = 1") + " VALUES";
		{
			auto c = acquire();
			c->BeginInsert(
			        "INSERT INTO " + cov_table +
			        " (tenant, diagnosis_id, revision, accepted_events, duplicate_events, conflicting_ids, "
			        "sources_with_gaps, rejected_events, clock_quality)" +
			        settings);
			c->SendInsertBlock(cov_block);
			c->EndInsert();
			c.done();
		}

		if (diagnosis.edges_size() > 0) {
			auto edge_table = qualified("causality_edges_v1");
			auto e_tenant = std::make_shared<ch::ColumnString>();
			auto e_id = std::make_shared<ch::ColumnString>();
			auto e_rev = std::make_shared<ch::ColumnUInt64>();
			auto e_psrc = std::make_shared<ch::ColumnString>();
			auto e_pseq = std::make_shared<ch::ColumnUInt64>();
			auto e_dsrc = std::make_shared<ch::ColumnString>();
			auto e_dseq = std::make_shared<ch::ColumnUInt64>();
			auto e_rel = std::make_shared<ch::ColumnString>();
			auto e_grade = std::make_shared<ch::ColumnString>();
			auto e_rule = std::make_shared<ch::ColumnString>();
			auto e_reason = std::make_shared<ch::ColumnString>();
			for (const auto& edge : diagnosis.edges()) {
				e_tenant->Append(std::string(tenant));
				e_id->Append(job.id);
				e_rev->Append(job.revision);
				e_psrc->Append(edge.prerequisite().source_instance());
				e_pseq->Append(edge.prerequisite().sequence());
				e_dsrc->Append(edge.dependent().source_instance());
				e_dseq->Append(edge.dependent().sequence());
				e_rel->Append(causality::v1::Relation_Name(edge.relation()));
				e_grade->Append(causality::v1::EvidenceGrade_Name(edge.grade()));
				e_rule->Append(edge.rule());
				e_reason->Append(edge.reason());
			}
			ch::Block edge_block;
			edge_block.AppendColumn("tenant", e_tenant);
			edge_block.AppendColumn("diagnosis_id", e_id);
			edge_block.AppendColumn("revision", e_rev);
			edge_block.AppendColumn("prerequisite_source", e_psrc);
			edge_block.AppendColumn("prerequisite_seq", e_pseq);
			edge_block.AppendColumn("dependent_source", e_dsrc);
			edge_block.AppendColumn("dependent_seq", e_dseq);
			edge_block.AppendColumn("relation", e_rel);
			edge_block.AppendColumn("grade", e_grade);
			edge_block.AppendColumn("rule", e_rule);
			edge_block.AppendColumn("reason", e_reason);
			auto ec = acquire();
			ec->BeginInsert("INSERT INTO " + edge_table +
			                " (tenant, diagnosis_id, revision, prerequisite_source, prerequisite_seq, "
			                "dependent_source, dependent_seq, relation, grade, rule, reason)" +
			                settings);
			ec->SendInsertBlock(edge_block);
			ec->EndInsert();
			ec.done();
		}
		if (diagnosis.has_manifest())
			verify_publication(tenant, job.id, diagnosis);
		// Only the final record exposes the revision to readers and advances the watermark.
		if (command_state(tenant, job.id, kCancellation).empty())
			append_diagnosis(tenant, job.id, kResult, job.revision, job.input_cutoff,
			                 diagnosis.SerializeAsString(), nullptr, input_hash);
	}
}

void Store::save_artifact(std::string_view tenant, std::string_view id, uint64_t revision, int64_t cutoff,
                          causality::ArtifactKind kind, const causality::Artifact& artifact) {
	if (!revision || id.empty() || id.size() > 128 || artifact.data.empty() ||
	    artifact.data.size() > (kind == causality::ArtifactKind::input ? (33u << 20) : 65536u) ||
	    sha256_hex(artifact.data) != artifact.digest)
		throw Error("invalid diagnosis artifact");
	ch::Block b;
	append_scalar<ch::ColumnString>(b, "tenant", std::string(tenant));
	append_scalar<ch::ColumnString>(b, "id", std::string(id));
	append_scalar<ch::ColumnUInt64>(b, "revision", revision);
	append_scalar<ch::ColumnInt64>(b, "cutoff", cutoff);
	append_scalar<ch::ColumnUInt8>(b, "kind", static_cast<uint8_t>(kind));
	append_scalar<ch::ColumnString>(b, "digest", artifact.digest);
	append_scalar<ch::ColumnString>(b, "data", artifact.data);
	uint32_t contract = 0;
	std::string model, rules, payloads;
	std::set<std::string> names;
	if (kind == causality::ArtifactKind::input) {
		const auto input = decode_message<causality::v1::WindowInput>(artifact.data);
		for (const auto* list : {&input.events(), &input.lifecycle_context(), &input.sequence_context()})
			for (const auto& event : *list) {
				contract = std::max(contract, event.contract_revision());
				const auto* field = event.GetDescriptor()->FindFieldByNumber(event.payload_case());
				if (field)
					names.emplace(field->name());
			}
		for (const auto& name : names) {
			if (!payloads.empty())
				payloads += ",";
			payloads += name;
		}
		model = input.solver_policy().algorithm_version();
		rules = input.solver_policy().rule_version();
	}
	append_scalar<ch::ColumnUInt32>(b, "reader_contract", contract);
	append_scalar<ch::ColumnString>(b, "solver_model", model);
	append_scalar<ch::ColumnString>(b, "solver_rules", rules);
	append_scalar<ch::ColumnString>(b, "reader_payloads", payloads);
	auto sql = "INSERT INTO " + qualified("causality_artifacts_v1") +
	           " (tenant,id,revision,cutoff,kind,digest,data,reader_contract,solver_model,solver_rules,reader_"
	           "payloads)";
	if (!opts_.cluster.empty())
		sql += " SETTINGS insert_distributed_sync=1";
	auto c = acquire();
	c->BeginInsert(sql + " VALUES");
	c->SendInsertBlock(b);
	c->EndInsert();
	c.done();
}
std::vector<causality::Artifact> Store::active_calibrations(std::string_view tenant, uint64_t revision,
                                                            const std::vector<std::string>& digests) {
	if (digests.empty())
		return {};
	if (digests.size() > 256)
		throw Error("calibration selection limit");
	Where w;
	std::string active;
	for (const auto& digest : digests) {
		if (!is_lower_hex(digest, 64))
			throw Error("invalid calibration digest");
		if (!active.empty())
			active += ",";
		active += w.param("String", digest);
	}
	ch::Query q(
	        std::format("SELECT DISTINCT digest,data FROM {} WHERE tenant={} AND revision={} AND cutoff=0 AND "
	                    "kind={} AND digest IN ({}) ORDER BY digest LIMIT 257{}",
	                    qualified("causality_artifacts_v1"), w.param("String", std::string(tenant)), revision,
	                    static_cast<uint8_t>(causality::ArtifactKind::calibration), active, query_settings()));
	q.SetParams(w.params);
	std::vector<causality::Artifact> rows;
	q.OnData([&](const ch::Block& b) {
		for (size_t i = 0; i < b.GetRowCount(); ++i) {
			auto digest = string_at(b[0], i), data = string_at(b[1], i);
			if (rows.size() >= 256 || data.size() > 65536 || sha256_hex(data) != digest)
				throw Error("corrupt calibration artifact");
			rows.push_back({std::move(digest), std::move(data)});
		}
	});
	auto c = acquire();
	c->Select(q);
	c.done();
	return rows;
}

std::vector<causality::Artifact> Store::artifacts(std::string_view tenant, std::string_view id, uint64_t revision,
                                                  int64_t cutoff, causality::ArtifactKind kind, size_t limit) {
	Where w;
	const bool snapshot = kind == causality::ArtifactKind::input;
	limit = std::min<size_t>(limit, snapshot ? 2 : 256);
	ch::Query q(
	        std::format("SELECT digest, any(data) FROM {} WHERE tenant={} AND id={} AND revision={} AND cutoff={} "
	                    "AND kind={} GROUP BY digest ORDER BY digest LIMIT {}{}",
	                    qualified("causality_artifacts_v1"), w.param("String", std::string(tenant)),
	                    w.param("String", std::string(id)), revision, cutoff, static_cast<uint8_t>(kind), limit,
	                    query_settings()));
	q.SetParams(w.params);
	std::vector<causality::Artifact> rows;
	q.OnData([&](const ch::Block& b) {
		for (size_t i = 0; i < b.GetRowCount(); ++i) {
			auto digest = string_at(b[0], i), data = string_at(b[1], i);
			if (data.size() > (snapshot ? (33UL << 20) : 65536UL) || sha256_hex(data) != digest) {
				if (snapshot)
					throw causality::InvalidSnapshot();
				throw Error("corrupt diagnosis artifact");
			}
			rows.push_back({std::move(digest), std::move(data)});
		}
	});
	auto c = acquire();
	c->Select(q);
	c.done();
	if (snapshot && rows.empty() && cutoff > 0 &&
	    cutoff < unix_nano(now() - std::chrono::days(opts_.diagnosis_ttl_days)))
		throw causality::SnapshotRetentionExceeded();
	return rows;
}
void Store::fail_job(std::string_view tenant, const causality::Job& job, std::string_view reason, int64_t retry_ns) {
	causality::v1::Diagnosis status;
	status.set_job_id(job.request.job_id());
	status.set_tenant(std::string(tenant));
	status.set_status(retry_ns ? "RETRYING" : "FAILED");
	status.set_parent_id(job.request.parent_id());
	status.set_round(job.request.round());
	*status.mutable_target() = job.request.target();
	status.set_attempt(job.attempts + 1);
	status.set_retry_after_ns(retry_ns);
	status.add_unknown_reasons(std::string(reason));
	append_diagnosis(tenant, job.id, retry_ns ? kRetry : kFailure, job.revision, retry_ns,
	                 status.SerializeAsString(), nullptr, std::to_string(job.attempts + 1));
}
std::vector<causality::Followup> Store::followups(std::string_view tenant, std::string_view parent,
                                                  std::string_view job) {
	if (parent.empty() && job.empty())
		throw Error("diagnosis listing requires a job or parent");
	Where w;
	auto filter = job.empty() ? std::string{} : " AND job=" + w.param("String", std::string(job));
	ch::Query q(
	        std::format("SELECT id, any(data) FROM {} WHERE tenant={} AND kind=1 AND parent={}{} GROUP BY id ORDER "
	                    "BY max(stored_at) DESC,id LIMIT 64{}",
	                    qualified(kDiagnosesTable), w.param("String", std::string(tenant)),
	                    w.param("String", std::string(parent)), filter, query_settings()));
	q.SetParams(w.params);
	std::vector<causality::Followup> result;
	q.OnData([&](const ch::Block& b) {
		for (size_t i = 0; i < b.GetRowCount(); ++i) {
			auto command = decode_message<causality::v1::DiagnosisRequest>(string_at(b[1], i));
			result.push_back({string_at(b[0], i), command.round(), command.trigger_deadline_ns() > 0});
		}
	});
	auto c = acquire();
	c->Select(q);
	c.done();
	return result;
}
}  // namespace etrace::storage::clickhouse
