#include "query/diagnosis.h"
#include "platform/url.h"
#include "query/evidence_health.h"
#include "query/original_wait.h"
#include "query/profile_http.h"

#include "analysis/chakra.h"
#include "query/impact.h"

#include <google/protobuf/json/json.h>
#include <nlohmann/json.hpp>

#include <algorithm>
#include <charconv>
#include <cstdint>
#include <map>
#include <optional>
#include <ranges>
#include <string_view>

#include "causality/engine.h"
#include "causality/replay.h"
#include "core/causality/facts.h"
#include "platform/digest.h"
#include "platform/hex.h"
#include "platform/http.h"
#include "platform/time.h"

namespace etrace::query {
namespace {

using namespace causality;
using Json = nlohmann::json;

struct ClientError {
	int status;
	const char* message;
};

template <class Number>
Number number(const httplib::Request& request, const char* name, Number fallback) {
	if (!request.has_param(name)) {
		return fallback;
	}
	auto text = request.get_param_value(name);
	Number out{};
	auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), out);
	if (error != std::errc() || end != text.data() + text.size()) {
		throw ClientError{400, "invalid numeric parameter"};
	}
	return out;
}

std::string encode(const google::protobuf::Message& message) {
	std::string result;
	google::protobuf::json::PrintOptions options;
	options.preserve_proto_field_names = true;
	options.always_print_fields_with_no_presence = true;
	if (!google::protobuf::json::MessageToJsonString(message, &result, options).ok()) {
		throw Error("failed to encode diagnosis");
	}
	return result;
}

Json advice(EvidenceHealth health) {
	return {{"state", health.state}, {"summary", health.summary}, {"action", health.action}};
}

Json simulation_json(const v1::Simulation& sim) {
	auto body = Json::parse(encode(sim));
	if (!sim.has_benefit_ns())
		body["benefit_ns"] = nullptr;
	if (!sim.has_signed_delta_ns())
		body["signed_delta_ns"] = nullptr;
	return body;
}

}  // namespace

DiagnosisRoutes::DiagnosisRoutes(causality::Repository& repo, std::string tenant, log::Logger log, const Auth& auth,
                                 std::vector<Calibration> calibrations, bool persist_calibrations,
                                 SimulationPolicy policy, telemetry::Registry* registry,
                                 storage::EvidenceReader* evidence)
    : repo_(repo),
      evidence_(evidence),
      tenant_(std::move(tenant)),
      log_(std::move(log)),
      auth_(auth),
      simulations_(repo, tenant_, std::move(calibrations), persist_calibrations, std::move(policy)),
      decisions_(registry ? &registry->counter_family("etrace_simulation_decisions_total",
                                                      "Simulation publication decisions by model and reason.")
                          : nullptr),
      errors_(registry ? &registry->histogram_family("etrace_validation_error_ratio",
                                                     "Relative errors on independent validation runs.")
                       : nullptr) {}

const AccessScope* DiagnosisRoutes::scope(const httplib::Request& req, std::string_view job, int denial) const {
	auto* access = auth_.restricted(req.get_header_value("Authorization"));
	if (access && !access->allows(job))
		throw ClientError{denial, denial == 404 ? "diagnosis or revision not found" : "job access denied"};
	return access;
}

void DiagnosisRoutes::routes(httplib::Server& server) {
	auto guarded = [this](auto run) {
		return [this, run](const httplib::Request& req, httplib::Response& res) {
			try {
				run(req, res);
			} catch (const ClientError& error) {
				http::write_json(res, error.status, Json{{"error", error.message}}.dump());
			} catch (ImpactError error) {
				if (error == ImpactError::missing)
					http::write_json(res, 404, R"({"error":"impact not found"})");
				else if (error == ImpactError::denied)
					http::write_json(res, 403, R"({"error":"job access denied"})");
				else
					http::write_json(res, 400, R"({"error":"invalid impact request or cursor"})");
			} catch (const causality::RequestConflict& e) {
				http::write_json(res, 409, Json{{"error", e.what()}}.dump());
			} catch (const std::exception& e) {
				log_.warn("diagnosis request failed", {{"err", e}});
				http::write_json(res, 503, R"({"error":"diagnosis storage unavailable"})");
			}
		};
	};
	auto read = [this](const httplib::Request& req, std::optional<uint64_t> revision = {}) {
		if (!revision && req.has_param("revision")) {
			revision = number<uint64_t>(req, "revision", 0);
			if (!*revision)
				throw ClientError{400, "invalid revision"};
		}
		auto report = repo_.diagnosis(tenant_, req.matches[1].str(), revision);
		if (!report) {
			throw ClientError{404, "diagnosis or revision not found"};
		}
		scope(req, report->job_id(), 404);
		if (req.get_param_value_count("revision") > 1 || req.get_param_value_count("snapshot_ref") > 1)
			throw ClientError{400, "ambiguous snapshot selector"};
		if (req.has_param("snapshot_ref")) {
			const auto ref = req.get_param_value("snapshot_ref");
			if (!revision || !is_lower_hex(ref, 64))
				throw ClientError{400, "snapshot requires revision and digest"};
			if (*revision != report->graph_revision() || ref != report->snapshot_ref())
				throw ClientError{409, "diagnosis snapshot changed"};
		}
		return std::move(*report);
	};
	server.Get("/api/v1/capabilities", guarded([this](const auto& req, auto& res) {
		           const auto node = req.get_param_value("node");
		           if (node.empty() || node.size() > 256) {
			           throw ClientError{400, "node is required"};
		           }
		           const auto job = req.get_param_value("job_id");
		           const auto* access = scope(req, job);
		           if (!job.empty() && !valid_query_token(job))
			           throw ClientError{400, "invalid job"};
		           auto observations = repo_.capabilities(tenant_, node, job);
		           const auto at = unix_nano(now());
		           Json body{{"node", node},
		                     {"checked_at_ns", std::to_string(at)},
		                     {"observation_limit_reached", observations.size() >= kCapabilityHistoryLimit},
		                     {"read_only", access && access->read_only},
		                     {"status", observations.empty() ? "UNKNOWN" : "OBSERVED"},
		                     {"observations", Json::array()}};
		           if (observations.empty())
			           body["health"] = advice(missing_heartbeat());
		           for (const auto& event : observations) {
			           if (event.host_id() != node || (!job.empty() && event.job_id() != job) ||
			               !event.has_capabilities())
				           throw Error("unexpected capability scope");
			           body["observations"].push_back(
			                   {{"provider", event.provider()},
			                    {"job_id", event.job_id()},
			                    {"stamp", Json::parse(encode(event.stamp()))},
			                    {"health", advice(heartbeat_health(event, at))},
			                    {"event", Json::parse(encode(event.id()))},
			                    {"capabilities", Json::parse(encode(event.capabilities()))}});
		           }
		           http::write_json(res, 200, body.dump());
	           }));
	server.Post("/api/v1/impacts", guarded([this](const auto& req, auto& res) {
		            if (req.body.size() > 8192)
			            throw ClientError{413, "impact request too large"};
		            v1::ImpactRequest command;
		            if (!google::protobuf::json::JsonStringToMessage(req.body, &command).ok())
			            throw ImpactError::invalid;
		            const auto credentials = req.get_header_value("Authorization");
		            const auto id =
		                    ImpactService(repo_, tenant_)
		                            .submit(std::move(command), auth_.restricted(credentials), credentials);
		            res.set_header("Location", "/api/v1/impacts/" + id);
		            http::write_json(res, 202, Json{{"impact_id", id}, {"status", "ACCEPTED"}}.dump());
	            }));
	server.Get(
	        R"(/api/v1/impacts/([0-9a-f]{64}))", guarded([this](const auto& req, auto& res) {
		        const auto credentials = req.get_header_value("Authorization");
		        auto cursor = req.get_param_value("cursor");
		        if (req.get_param_value_count("cursor") > 1 || (!cursor.empty() && !is_lower_hex(cursor, 64)))
			        throw ImpactError::cursor;
		        const auto id = req.matches[1].str();
		        auto page = ImpactService(repo_, tenant_)
		                            .read(id, auth_.restricted(credentials), credentials, cursor);
		        auto resource = Json::parse(encode(page.request.resource()));
		        Json body{{"impact_id", id},
		                  {"input_cutoff_ns", std::to_string(page.request.input_cutoff_ns())},
		                  {"status", page.status},
		                  {"revision", "1"},
		                  {"boundaries", page.boundaries},
		                  {"topology_refs", page.topology},
		                  {"next_cursor", page.next_cursor},
		                  {"targets", Json::array()}};
		        if (page.request.has_index_status())
			        body["index_status"] = Json::parse(encode(page.request.index_status()));
		        SolveBudget impact_budget;
		        impact_budget.deadline = std::chrono::steady_clock::now() + 5s;
		        for (auto& match : page.targets) {
			        if (page.status == "COMPLETE")
				        simulations_.validate_impact(match.diagnosis, match.job, match.snapshot,
				                                     match.target, impact_budget);
			        auto row = Json::parse(encode(match.target));
			        row["job_id"] = match.job;
			        row["exposure"] = true;
			        row["matched_resource"] = resource;
			        row["snapshot_ref"] = match.snapshot;
			        row["diagnosis_ref"] = "/api/v1/diagnoses/" + match.diagnosis + "?revision=1";
			        body["targets"].push_back(std::move(row));
		        }
		        http::write_json(res, 200, body.dump());
	        }));
	server.Get("/api/v1/targets", guarded([this](const auto& req, auto& res) {
		           const auto job_id = req.get_param_value("job_id");
		           auto trace = req.get_param_value("trace_id");
		           const auto end = number<int64_t>(req, "end_ns", unix_nano(now()));
		           const auto begin =
		                   number<int64_t>(req, "begin_ns", end > 60000000000LL ? end - 60000000000LL : 0);
		           if (!valid_query_token(job_id) || begin <= 0 || end <= begin || end - begin > kMaxWindowNs ||
		               begin < unix_nano(now() - 24h) || end > unix_nano(now()) ||
		               (!trace.empty() && !is_lower_hex(trace, 32)))
			           throw ClientError{400, "invalid job, completed time window or trace"};
		           const auto* access = scope(req, job_id);
		           causality::Job job;
		           job.trace_filter = trace;
		           job.request.set_job_id(job_id);
		           job.request.set_begin_ns(begin);
		           job.request.set_end_ns(end);
		           job.revision = 1;
		           job.input_cutoff = unix_nano(now());
		           const causality::SolveBudget budget;
		           const auto input = repo_.load(tenant_, job, budget.max_events, budget.max_input_bytes);
		           Json result{{"read_only", access && access->read_only},
		                       {"begin_ns", std::to_string(begin)},
		                       {"end_ns", std::to_string(end)},
		                       {"truncated", input.truncated()},
		                       {"targets", Json::array()}};
		           std::vector<const v1::Event*> items;
		           for (const auto& event : input.events()) {
			           if (event.has_capabilities() || event.has_gap() || event.has_group_membership() ||
			               event.has_coverage_manifest() || event.has_device_stall() || !valid(event))
				           continue;
			           if (!trace.empty() && trace != hex_encode(std::span(reinterpret_cast<const uint8_t*>(
			                                                                       event.trace_id().data()),
			                                                               event.trace_id().size())))
				           continue;
			           items.push_back(&event);
		           }
		           std::ranges::sort(items, [](const auto* a, const auto* b) {
			           if (a->stamp().normalized_ns() != b->stamp().normalized_ns())
				           return a->stamp().normalized_ns() > b->stamp().normalized_ns();
			           return key(a->id()) < key(b->id());
		           });
		           for (auto* e : items) {
			           if (result["targets"].size() >= 256) {
				           result["truncated"] = true;
				           break;
			           }
			           Json row{
			                   {"event", Json::parse(encode(e->id()))},
			                   {"host", e->host_id()},
			                   {"provider", e->provider()},
			                   {"time_ns", std::to_string(e->stamp().normalized_ns())},
			                   {"kind",
			                    std::string(
			                            e->GetDescriptor()->FindFieldByNumber(e->payload_case())->name())}};
			           if (e->has_wait())
				           row["relation"] = v1::Relation_Name(e->wait().completion_relation());
			           if (e->has_execution())
				           row["work"] = v1::WorkKind_Name(e->execution().kind());
			           if (e->has_workload_phase()) {
				           row["phase"] = e->workload_phase().phase();
				           row["scope"] = e->workload_phase().measurement_scope();
				           row["engine_version"] = e->workload_phase().engine_version();
			           }
			           if (e->has_collective()) {
				           row["group"] = e->collective().group_uuid();
				           row["membership_epoch"] = std::to_string(e->collective().membership_epoch());
				           row["sequence_namespace"] = e->collective().sequence_namespace();
				           row["collective_sequence"] = std::to_string(e->collective().sequence());
				           row["rank"] = e->collective().rank();
				           row["phase"] = v1::Phase_Name(e->collective().phase());
				           row["operation"] = e->collective().operation().name();
			           }
			           result["targets"].push_back(std::move(row));
		           }
		           http::write_json(res, 200, result.dump());
	           }));
	server.Get("/api/v1/diagnoses", guarded([this](const auto& req, auto& res) {
		           const auto job = req.get_param_value("job_id");
		           if (!valid_query_token(job))
			           throw ClientError{400, "valid job required"};
		           const auto* access = scope(req, job);
		           Json items = Json::array();
		           for (const auto& item : repo_.followups(tenant_, {}, job))
			           items.push_back({{"id", item.id}, {"automatic", item.automatic}});
		           http::write_json(res, 200,
		                            Json{{"items", items}, {"read_only", access && access->read_only}}.dump());
	           }));
	server.Post("/api/v1/diagnoses", guarded([this](const auto& req, auto& res) {
		            const auto key = req.get_header_value("Idempotency-Key");
		            if (!valid_query_token(key) || req.body.size() > 8192) {
			            throw ClientError{400, "invalid idempotency key or request size"};
		            }
		            v1::DiagnosisRequest command;
		            if (!google::protobuf::json::JsonStringToMessage(req.body, &command).ok() ||
		                !command.parent_id().empty() || command.round() || command.trigger_deadline_ns() ||
		                command.parent_revision() || command.has_impact() || command.has_trigger() ||
		                !command.capture_ref().empty() || !command.trials().empty() ||
		                !valid_query_token(command.job_id()) || !valid(command.target()) ||
		                command.begin_ns() <= 0 || command.end_ns() <= command.begin_ns() ||
		                command.end_ns() - command.begin_ns() > kMaxWindowNs ||
		                command.begin_ns() < unix_nano(now() - 24h) || command.end_ns() > unix_nano(now())) {
			            throw ClientError{400, "invalid job, completed window or target"};
		            }
		            const auto* access = scope(req, command.job_id());
		            const auto previous = sha256_hex(key + ":" + command.SerializeAsString());
		            const auto id = access ? sha256_hex("diagnosis:scoped:" + command.job_id() + ":" + key)
		                            : repo_.diagnosis(tenant_, previous, {})
		                                    ? previous
		                                    : sha256_hex("diagnosis:v2:" + key);
		            repo_.submit(tenant_, id, command);
		            res.set_header("Location", "/api/v1/diagnoses/" + id);
		            http::write_json(res, 202, Json{{"id", id}, {"status", "ACCEPTED"}}.dump());
	            }));
	server.Get(R"(/api/v1/diagnoses/([A-Za-z0-9_-]{1,128})/followups)",
	           guarded([this, read](const auto& req, auto& res) {
		           auto report = read(req);
		           Json children = Json::array();
		           for (const auto& child : repo_.followups(tenant_, req.matches[1].str(), report.job_id()))
			           children.push_back({{"id", child.id}, {"round", child.round}});
		           http::write_json(res, 200,
		                            Json{{"parent_id", report.parent_id()},
		                                 {"round", report.round()},
		                                 {"children", children}}
		                                    .dump());
	           }));
	server.Get(
	        R"(/api/v1/diagnoses/([A-Za-z0-9_-]{1,128}))", guarded([this, read](const auto& req, auto& res) {
		        auto report = read(req);
		        if (report.snapshot_expires_at_ns() > 0 && report.snapshot_expires_at_ns() <= unix_nano(now()))
			        report.set_snapshot_state("snapshot_expired");
		        report.clear_edges();
		        report.clear_nodes();
		        report.clear_collectives();
		        report.clear_aggregate_edges();
		        for (auto& gate : *report.mutable_aggregate_nodes()) {
			        gate.clear_members();
			        gate.clear_ready_bitmap();
		        }
		        const bool legacy = report.metric_semantics_version() < 2;
		        if (legacy)
			        report.clear_amplification();
		        auto body = Json::parse(encode(report));
		        body["evidence_health"] = advice(diagnosis_health(report));
		        auto* access = scope(req, report.job_id(), 404);
		        body["read_only"] = access && access->read_only;
		        body["trace_access"] = access == nullptr;
		        if (legacy && report.has_peer_gpu_impact_ns())
			        body["legacy_candidate"] = body["peer_gpu_impact_ns"];
		        if (legacy || !report.has_peer_gpu_impact_ns()) {
			        body["peer_gpu_impact_ns"] = nullptr;
		        }
		        if (!report.has_critical_path_delay_ns()) {
			        body["critical_path_delay_ns"] = nullptr;
		        }
		        http::write_json(res, 200, body.dump());
	        }));
	server.Get(
	        R"(/api/v1/diagnoses/([A-Za-z0-9_-]{1,128})/(claims|coverage|plans))",
	        guarded([this, read](const auto& req, auto& res) {
		        const auto revision = number<uint64_t>(req, "revision", 0);
		        const auto offset = number<int>(req, "offset", 0);
		        const auto limit = number<int>(req, "limit", 100);
		        if (!revision || offset < 0 || limit < 1 || limit > 500)
			        throw ClientError{400, "invalid page or missing snapshot revision"};
		        auto report = read(req, revision);
		        Json body{{"graph_revision", std::to_string(report.graph_revision())},
		                  {"snapshot_ref", report.snapshot_ref()},
		                  {"status", report.status()},
		                  {"metric_semantics_version", report.metric_semantics_version()},
		                  {"truncated", report.truncated()},
		                  {"next_offset", nullptr}};
		        auto page = [&](const char* name, const auto& items) {
			        if (offset > items.size())
				        throw ClientError{400, "offset exceeds snapshot size"};
			        body[name] = Json::array();
			        const int count = std::min(limit, items.size() - offset);
			        for (int i = 0; i < count; ++i)
				        body[name].push_back(Json::parse(encode(items.Get(offset + i))));
			        if (offset + count < items.size())
				        body["next_offset"] = offset + count;
		        };
		        const auto kind = req.matches[2].str();
		        if (kind == "claims")
			        page("claims", report.claims());
		        else if (kind == "coverage") {
			        body["coverage"] = Json::parse(encode(report.coverage()));
			        page("coverage_assessments", report.coverage_assessments());
		        } else {
			        page("probe_plans", report.probe_plans());
			        body["outcomes"] = Json::array();
			        auto rows = repo_.artifacts(tenant_, req.matches[1].str(), revision, 0,
			                                    ArtifactKind::plan_outcome, 256);
			        std::map<std::string, size_t> terminals;
			        std::vector<v1::PlanOutcome> audit;
			        for (const auto& row : rows) {
				        v1::PlanOutcome receipt;
				        if (sha256_hex(row.data) != row.digest || !receipt.ParseFromString(row.data) ||
				            receipt.job_id() != report.job_id() || receipt.revision() != revision ||
				            receipt.diagnosis_id() != req.matches[1].str())
					        throw Error("invalid plan audit");
				        if (receipt.delivery_revision()) {
					        auto [slot, first] =
					                terminals.try_emplace(receipt.plan_id(), audit.size());
					        if (!first) {
						        auto& existing = audit.at(slot->second);
						        if (existing.delivery_revision() < receipt.delivery_revision())
							        existing = std::move(receipt);
						        continue;
					        }
				        }
				        audit.push_back(std::move(receipt));
			        }
			        body["outcomes_truncated"] = rows.size() == 256 || audit.size() > 128;
			        std::ranges::stable_sort(audit, {}, &v1::PlanOutcome::observed_ns);
			        for (const auto& receipt : audit)
				        if (body["outcomes"].size() < 128)
					        body["outcomes"].push_back(Json::parse(encode(receipt)));
		        }
		        http::write_json(res, 200, body.dump());
	        }));
	server.Get(R"(/api/v1/diagnoses/([A-Za-z0-9_-]{1,128})/aggregates/([a-f0-9]{64}))",
	           guarded([read](const auto& req, auto& res) {
		           const auto revision = number<uint64_t>(req, "revision", 0);
		           const auto offset = number<int>(req, "offset", 0);
		           const auto limit = number<int>(req, "limit", 100);
		           if (!revision || offset < 0 || limit < 1 || limit > 500)
			           throw ClientError{400, "invalid page or missing snapshot revision"};
		           auto report = read(req, revision);
		           auto id = req.matches[2].str();
		           for (auto& node : *report.mutable_aggregate_nodes()) {
			           if (node.aggregate_id() != id)
				           continue;
			           const int count = node.members_size();
			           if (offset > count)
				           throw ClientError{400, "offset exceeds membership size"};
			           const int next = offset + std::min(limit, count - offset);
			           node.mutable_members()->DeleteSubrange(next, count - next);
			           node.mutable_members()->DeleteSubrange(0, offset);
			           auto body = Json::parse(encode(node));
			           body["graph_revision"] = std::to_string(report.graph_revision());
			           body["member_count"] = count;
			           body["next_offset"] = nullptr;
			           if (next < count)
				           body["next_offset"] = next;
			           body["display_truncated"] = next < count || offset > 0;
			           body["truncated"] = report.truncated();
			           http::write_json(res, 200, body.dump());
			           return;
		           }
		           throw ClientError{404, "aggregate not found"};
	           }));
	server.Get(R"(/api/v1/diagnoses/([A-Za-z0-9_-]{1,128})/evidence)",
	           guarded([this, read](const auto& req, auto& res) {
		           const auto revision = number<uint64_t>(req, "revision", 0);
		           const auto ref = req.get_param_value("ref");
		           if (!revision || !is_lower_hex(ref, 64) || req.get_param_value_count("ref") != 1 ||
		               req.get_param_value_count("revision") != 1)
			           throw ClientError{400, "expected evidence reference and revision"};
		           const auto report = read(req, revision);
		           if (!evidence_ || report.graph_revision() != revision)
			           throw ClientError{404, "diagnosis or revision not found"};
		           const auto format = req.get_param_value("format");
		           if (req.get_param_value_count("format") > 1 ||
		               (!format.empty() && format != "json" && format != "pprof"))
			           throw ClientError{400, "invalid evidence format"};
		           std::optional<storage::EvidenceLookup> result;
		           try {
			           result = original_wait(*evidence_, tenant_, report, ref);
		           } catch (const Error& e) {
			           log_.warn("wait evidence read failed", {{"revision", revision}, {"err", e}});
			           throw ClientError{503, "PROFILE_BACKEND_UNAVAILABLE"};
		           }
		           if (!result)
			           throw ClientError{404, "diagnosis or revision not found"};
		           if (format == "pprof")
			           return send_wait_profile(
			                   res, *result,
			                   "#tab=causality&diagnosis=" + path_escape(req.matches[1].str()) +
			                           "&revision=" + std::to_string(revision) + "&ref=" + ref);
		           res.set_header("Cache-Control", "private, no-store");
		           http::write_json(res, 200, wait_json(*result, revision, ref).dump());
	           }));
	server.Get(R"(/api/v1/diagnoses/([A-Za-z0-9_-]{1,128})/graph)", guarded([read](const auto& req, auto& res) {
		           auto revision = number<uint64_t>(req, "revision", 0);
		           auto offset = number<int>(req, "offset", 0);
		           auto limit = number<int>(req, "limit", 100);
		           if (offset < 0 || (offset > 0 && !revision) || limit <= 0 || limit > 500) {
			           throw ClientError{400, "invalid pagination or missing snapshot revision"};
		           }
		           auto report = read(req, revision ? std::optional(revision) : std::nullopt);
		           const auto type = req.get_param_value("type");
		           if (!type.empty() && type != "nodes" && type != "edges" && type != "aggregate_edges") {
			           throw ClientError{400, "invalid graph item type"};
		           }
		           const bool nodes = type == "nodes";
		           const bool aggregate = type == "aggregate_edges";
		           const int size = nodes       ? report.nodes_size()
		                            : aggregate ? report.aggregate_edges_size()
		                                        : report.edges_size();
		           if (offset > size) {
			           throw ClientError{400, "graph offset exceeds snapshot size"};
		           }
		           const auto key = nodes ? "nodes" : aggregate ? "aggregate_edges" : "edges";
		           Json body{{"status", report.status()},
		                     {"snapshot_ref", report.snapshot_ref()},
		                     {"graph_revision", std::to_string(report.graph_revision())},
		                     {"truncated", report.truncated()},
		                     {key, Json::array()},
		                     {"next_offset", nullptr}};
		           const int count = std::min(size - offset, limit);
		           for (int i = 0; i < count; ++i) {
			           if (aggregate) {
				           body[key].push_back(Json::parse(encode(report.aggregate_edges(offset + i))));
			           } else if (nodes) {
				           body[key].push_back(Json::parse(encode(report.nodes(offset + i))));
			           } else {
				           body[key].push_back(Json::parse(encode(report.edges(offset + i))));
			           }
		           }
		           if (offset + count < size) {
			           body["next_offset"] = offset + count;
		           }
		           http::write_json(res, 200, body.dump());
	           }));
	server.Get(R"(/api/v1/diagnoses/([A-Za-z0-9_-]{1,128})/critical-path)",
	           guarded([read](const auto& req, auto& res) {
		           auto report = read(req);
		           report.clear_edges();
		           report.clear_nodes();
		           report.clear_collectives();
		           http::write_json(res, 200, encode(report));
	           }));
	server.Get(R"(/api/v1/diagnoses/([A-Za-z0-9_-]{1,128})/collectives)",
	           guarded([read](const auto& req, auto& res) {
		           auto report = read(req);
		           report.clear_edges();
		           report.clear_nodes();
		           report.clear_critical_path();
		           http::write_json(res, 200, encode(report));
	           }));
	server.Get(R"(/api/v1/diagnoses/([A-Za-z0-9_-]{1,128})/chakra)", guarded([read](const auto& req, auto& res) {
		           auto revision = number<uint64_t>(req, "revision", 0);
		           auto report = read(req, revision ? std::optional(revision) : std::nullopt);
		           http::write_json(res, 200, causality::export_chakra_et_json(report));
	           }));
	server.Post(
	        R"(/api/v1/diagnoses/([A-Za-z0-9_-]{1,128})/simulate)",
	        guarded([this, read](const auto& req, auto& res) {
		        v1::SimulationRequest scenario;
		        if (req.body.size() > 65536 ||
		            !google::protobuf::json::JsonStringToMessage(req.body, &scenario).ok() ||
		            !scenario.graph_revision() || scenario.interventions().empty() ||
		            scenario.interventions_size() > 128 ||
		            !std::ranges::all_of(scenario.interventions(), valid_intervention))
			        throw ClientError{400, "invalid simulation request"};
		        const auto id = req.matches[1].str();
		        const auto revision = scenario.graph_revision();
		        const auto report = read(req, revision);
		        if (report.graph_revision() != revision)
			        throw ClientError{409, "a published graph revision is required"};
		        const std::vector<v1::Intervention> changes(scenario.interventions().begin(),
		                                                    scenario.interventions().end());
		        SolveBudget budget;
		        budget.deadline = std::chrono::steady_clock::now() + 5s;
		        const auto sim = simulations_.run(id, report, changes, budget);
		        if (errors_ && sim.has_validation()) {
			        const auto& domain = sim.applicability();
			        const auto workload = domain.contains("workload") ? domain.at("workload") : "unknown";
			        auto observe = [&](const char* estimate, double value) {
				        errors_->Add({{"model", sim.model()},
				                      {"workload_class", workload},
				                      {"estimate", estimate}},
				                     std::vector<double>{.001, .005, .01, .025, .05, .1, .2, .5, 1.,
				                                         2.})
				                .Observe(value);
			        };
			        if (sim.validation().has_baseline_relative_error())
				        observe("baseline", sim.validation().baseline_relative_error());
			        if (sim.validation().has_delta_relative_error())
				        observe("delta", sim.validation().delta_relative_error());
		        }
		        if (decisions_)
			        decisions_
			                ->Add({{"model", sim.model().empty() ? "unknown" : sim.model()},
			                       {"reason", sim.rejection_reasons().empty() ? sim.status()
			                                                                  : sim.rejection_reasons(0)}})
			                .Increment();
		        http::write_json(res, 200, simulation_json(sim).dump());
	        }));
	server.Get(R"(/api/v1/diagnoses/([A-Za-z0-9_-]{1,128})/simulations/([0-9a-f]{64}))",
	           guarded([this, read](const auto& req, auto& res) {
		           const auto revision = number<uint64_t>(req, "revision", 0);
		           if (!revision)
			           throw ClientError{400, "a published revision is required"};
		           const auto report = read(req, revision);
		           const auto id = req.matches[1].str();
		           const auto key = req.matches[2].str();
		           if (report.graph_revision() != revision)
			           throw ClientError{404, "simulation not found"};
		           auto history = Json::array();
		           for (const auto& item : simulations_.history(id, revision, key)) {
			           auto value = simulation_json(item.prediction);
			           value["invalidated"] = !item.invalidation_reason.empty();
			           value["invalidation_reason"] = item.invalidation_reason;
			           history.push_back(std::move(value));
		           }
		           if (history.empty())
			           throw ClientError{404, "simulation not found"};
		           http::write_json(res, 200,
		                            Json{{"scenario_key", key},
		                                 {"graph_revision", std::to_string(revision)},
		                                 {"predictions", history}}
		                                    .dump());
	           }));
	server.Post(R"(/api/v1/diagnoses/([A-Za-z0-9_-]{1,128})/cancel)",
	            guarded([this, read](const auto& req, auto& res) {
		            read(req);
		            if (!repo_.cancel(tenant_, req.matches[1].str())) {
			            throw ClientError{404, "diagnosis not found"};
		            }
		            http::write_json(res, 200, R"({"status":"CANCELLED"})");
	            }));
}

}  // namespace etrace::query
