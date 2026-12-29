#include <set>
#include <tuple>
#include "platform/time.h"
#include "storage/clickhouse/detail.h"

namespace etrace::storage::clickhouse {
using namespace detail;

void Store::verify_publication(std::string_view tenant, std::string_view id, const causality::v1::Diagnosis& report,
                               bool historical) {
	using Edge = std::tuple<std::string, uint64_t, std::string, uint64_t, std::string, std::string, std::string,
	                        std::string>;
	std::set<Edge> pending;
	for (const auto& edge : report.edges()) {
		pending.emplace(edge.prerequisite().source_instance(), edge.prerequisite().sequence(),
		                edge.dependent().source_instance(), edge.dependent().sequence(),
		                causality::v1::Relation_Name(edge.relation()),
		                causality::v1::EvidenceGrade_Name(edge.grade()), edge.rule(), edge.reason());
	}
	Where where;
	const auto scope = std::format("tenant={} AND revision={} AND ", where.param("String", std::string(tenant)),
	                               report.graph_revision());
	const auto task = where.param("String", std::string(id));
	const auto settings = query_settings() + ",skip_unavailable_shards=0";
	const auto& expected = report.coverage();
	size_t proofs = 0;
	ch::Query coverage(std::format(
	        "SELECT DISTINCT "
	        "accepted_events,duplicate_events,conflicting_ids,sources_with_gaps,rejected_events,clock_quality "
	        "FROM {} WHERE {}diagnosis_id={} LIMIT 2{}",
	        qualified("causality_coverage_v1"), scope, task, settings));
	coverage.SetParams(where.params);
	coverage.OnData([&](const ch::Block& b) {
		for (size_t i = 0; i < b.GetRowCount(); ++i) {
			if (++proofs != 1 || number_at<uint32_t>(b[0], i) != expected.accepted_events() ||
			    number_at<uint32_t>(b[1], i) != expected.duplicate_events() ||
			    number_at<uint32_t>(b[2], i) != expected.conflicting_ids() ||
			    number_at<uint32_t>(b[3], i) != expected.sources_with_gaps() ||
			    number_at<uint32_t>(b[4], i) != expected.rejected_events() ||
			    string_at(b[5], i) != report.clock_quality())
				throw causality::InvalidSnapshot();
		}
	});
	ch::Query edges(std::format(
	        "SELECT DISTINCT "
	        "prerequisite_source,prerequisite_seq,dependent_source,dependent_seq,relation,grade,rule,reason "
	        "FROM {} WHERE {}diagnosis_id={} LIMIT {}{}",
	        qualified("causality_edges_v1"), scope, task, pending.size() + 1, settings));
	edges.SetParams(where.params);
	edges.OnData([&](const ch::Block& b) {
		for (size_t i = 0; i < b.GetRowCount(); ++i) {
			if (!pending.erase(Edge{string_at(b[0], i), number_at<uint64_t>(b[1], i), string_at(b[2], i),
			                        number_at<uint64_t>(b[3], i), string_at(b[4], i), string_at(b[5], i),
			                        string_at(b[6], i), string_at(b[7], i)}))
				throw causality::InvalidSnapshot();
		}
	});
	ch::Query artifact(
	        std::format("SELECT DISTINCT digest,lower(hex(SHA256(data))) FROM {} WHERE {}id={} AND kind=1 AND "
	                    "cutoff={} LIMIT 2{}",
	                    qualified("causality_artifacts_v1"), scope, task, report.manifest().cutoff_ns(), settings));
	artifact.SetParams(where.params);
	size_t snapshots = 0;
	artifact.OnData([&](const ch::Block& b) {
		for (size_t i = 0; i < b.GetRowCount(); ++i) {
			if (++snapshots != 1 || string_at(b[0], i) != report.snapshot_ref() ||
			    string_at(b[1], i) != report.snapshot_ref())
				throw causality::InvalidSnapshot();
		}
	});
	auto conn = acquire();
	conn->Select(coverage);
	conn->Select(edges);
	conn->Select(artifact);
	conn.done();
	const bool expired = historical && report.snapshot_expires_at_ns() > 0 &&
	                     report.snapshot_expires_at_ns() <= unix_nano(now());
	if (proofs != 1 || !pending.empty() || (snapshots != 1 && !expired))
		throw Error("publication components not yet visible");
}
}  // namespace etrace::storage::clickhouse
