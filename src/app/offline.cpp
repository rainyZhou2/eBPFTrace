#include "app/offline.h"

#include <fcntl.h>
#include <google/protobuf/json/json.h>
#include <unistd.h>
#include <charconv>

#include "platform/flags.h"
#include "platform/lifecycle.h"
#include "query/pprof.h"
#include "recorder/io.h"
#include "recorder/redact.h"
#include "recorder/regression.h"
#include "recorder/validate.h"
#include "toolkit/analyze.h"
#include "toolkit/merge.h"
#include "wire/wire.h"

namespace etrace::app::offline {
namespace {
namespace pb = recorder::pb;
using recorder::ArchiveReader;
using report::Json;
struct Options {
	std::string input, output, format = "json", kind = "archive", target, impact, manifest, before, after, window;
	bool require_complete = false, verify = false, derive = false;
	bool rule_diff = false;
	std::string remove_evidence;
	recorder::Derivation derivation;
	uint32_t timeout = 30000;
	int fd = -1;
	recorder::ReaderLimits limits;
	toolkit::ReceiptInput coverage;
	toolkit::PreviousMerge previous;
	toolkit::Request request;
};

Options parse(const std::string& name, const std::vector<std::string>& args, std::ostream& err) {
	Options o;
	std::string max_bytes = std::to_string(o.limits.archive_bytes);
	flags::FlagSet fs(name, err);
	if (name == "merge") {
		fs.string("manifest", o.manifest, "etrace.run/v1 inventory");
		fs.string("coverage", o.coverage.file, "independent etrace.coverage/v1 or v2 receipt");
		fs.string("coverage-sha256", o.coverage.sha256, "pinned SHA-256 of the independent receipt");
		fs.string("previous", o.previous.file, "previous merged archive for a new immutable revision");
		fs.string("previous-id", o.previous.archive_id, "expected archive_id of the prior merge");
	} else if (name == "compare") {
		fs.string("before", o.before, "original archive");
		fs.string("after", o.after, "later archive");
		fs.boolean("rule-diff", o.rule_diff, "compare execution edges, branches and metric changes");
	} else
		fs.string("input", o.input, "input file");
	if (name == "analyze" || name == "report") {
		fs.integer("input-fd", o.fd, "inherited read-only regular file descriptor (3 or greater)");
		fs.string("max-input-bytes", max_bytes, "lower the input size limit");
		fs.boolean("derive", o.derive, "derive new windows from captured facts");
		fs.string("target", o.target, "EventId ProtoJSON file");
		fs.string("device-policy", o.request.device_policy_file,
		          "reader device registrations for --derive --target");
		fs.string("device-policy-sha256", o.request.device_policy_sha256,
		          "independently pinned device policy SHA-256");
		fs.string("impact", o.impact, "ImpactFilter ProtoJSON file for resource analysis");
		fs.string("input-kind", o.kind, "archive, window_pb or impact_pb");
		if (name == "report")
			o.format = "html";
	}
	if (name == "inspect")
		fs.boolean("verify", o.verify, "verify archive integrity");
	if (name == "export") {
		fs.string("remove-evidence", o.remove_evidence, "proof EventId ProtoJSON file for negative-archive");
		fs.string("rules", o.derivation.rules, "explicit rule version for reruled-archive");
		fs.string("reason", o.derivation.reason, "reason for rule reanalysis");
	}
	if (name == "export" || name == "analyze" || name == "report" || name == "compare")
		fs.string("window", o.window, "zero-based sealed window index");
	if (name != "merge")
		fs.string(
		        "format", o.format,
		        "json, html, pprof, window-pb, impact-pb, redacted-archive, regression-archive or "
		        "minimized-archive, negative-archive, reruled-archive, diagnosis-json or saved-diagnosis-json");
	fs.string("out", o.output, "new output file");
	fs.boolean("require-complete", o.require_complete, "return 5 on partial results");
	fs.unsigned32("timeout-ms", o.timeout, "deadline in milliseconds");
	if (!fs.parse(args).empty() || !o.timeout || o.timeout > 300000)
		throw toolkit::InvalidInput("invalid arguments or deadline");
	if (name == "merge") {
		if (o.manifest.empty() || o.output.empty())
			throw toolkit::InvalidInput("merge requires --manifest and --out");
	} else if (name == "compare") {
		if (o.before.empty() || o.after.empty())
			throw toolkit::InvalidInput("compare requires --before and --after");
	} else if ((o.fd != -1 && o.fd < 3) || (o.input.empty() == (o.fd == -1)))
		throw toolkit::InvalidInput("specify exactly one input file or inherited descriptor");
	uint64_t limit = 0;
	const auto* last = max_bytes.data() + max_bytes.size();
	auto parsed_limit = std::from_chars(max_bytes.data(), last, limit);
	if (parsed_limit.ec != std::errc{} || parsed_limit.ptr != last || !limit || limit > o.limits.archive_bytes)
		throw toolkit::InvalidInput("invalid input size limit");
	o.limits.archive_bytes = limit;
	if (!o.window.empty()) {
		uint32_t index = 0;
		auto end = o.window.data() + o.window.size();
		auto [ptr, code] = std::from_chars(o.window.data(), end, index);
		if (code != std::errc{} || ptr != end || index >= 65536)
			throw toolkit::InvalidInput("invalid window index");
		o.request.window = index;
	}
	if (o.kind != "archive" && o.kind != "window_pb" && o.kind != "impact_pb")
		throw toolkit::InvalidInput("invalid input kind");
	if ((!o.derive && (!o.target.empty() || !o.impact.empty())) || (o.derive && o.request.window) ||
	    (o.kind != "archive" && (o.derive || o.request.window)) || (!o.target.empty() && !o.impact.empty()))
		throw toolkit::InvalidInput("incompatible derive options");
	o.request.derive = o.derive;
	if (name == "export" && o.output.empty())
		throw toolkit::InvalidInput("export requires --out");
	if (name == "export" && ((o.format == "negative-archive") != !o.remove_evidence.empty() ||
	                         (o.format == "reruled-archive") != !o.derivation.rules.empty() ||
	                         (o.format == "reruled-archive") != !o.derivation.reason.empty()))
		throw toolkit::InvalidInput(
		        "negative-archive needs --remove-evidence; reruled-archive needs --rules and --reason");
	if (name == "export" && o.format != "pprof" && o.format != "window-pb" && o.format != "impact-pb" &&
	    o.format != "minimized-archive" && o.format != "negative-archive" && o.format != "reruled-archive" &&
	    o.format != "redacted-archive" && o.format != "regression-archive" && o.format != "diagnosis-json" &&
	    o.format != "saved-diagnosis-json")
		throw toolkit::InvalidInput("unknown export format");
	if (name != "export" && o.format != "json" && !((name == "report" || name == "analyze") && o.format == "html"))
		throw toolkit::InvalidInput("unknown output format");
	return o;
}

void write_exclusive(const std::filesystem::path& path, std::string_view data) {
	auto dir = recorder::io::parent(path);
	auto name = path.filename().string();
	auto tmp = name + ".partial";
	recorder::io::File file(
	        ::openat(dir.get(), tmp.c_str(), O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC | O_NOFOLLOW, 0600));
	try {
		file.write(data);
		file.sync();
		recorder::io::publish(dir.get(), tmp, name);
	} catch (...) {
		if (::unlinkat(dir.get(), tmp.c_str(), 0) && errno != ENOENT)
			recorder::io::fail("remove failed export");
		throw;
	}
}

std::string load(const std::string& path, size_t limit, int fd = -1) {
	auto file = fd < 0 ? recorder::io::open(path, O_RDONLY) : recorder::io::duplicate(fd);
	auto size = file.size();
	if (size > limit)
		throw toolkit::Limit("input too large");
	return file.read(0, size);
}

std::string pprof(const ArchiveReader& reader, const causality::SolveBudget& budget) {
	query::pprof::Profile p;
	p.sample_types = {{"off_cpu", "nanoseconds"}, {"waits", "count"}};
	p.period_type = p.sample_types.front();
	p.period = 1;
	size_t remaining = budget.max_input_bytes;
	for (auto& frame : reader.index().frames()) {
		if (frame.kind() != pb::BATCH)
			continue;
		toolkit::checkpoint(budget);
		if (frame.raw_len() > remaining)
			throw toolkit::Limit("profile byte budget exhausted");
		remaining -= frame.raw_len();
		etrace::v1::Batch b;
		recorder::validation::parse(b, reader.read(frame.ordinal()));
		auto batch = wire::from_proto(b);
		for (const auto& s : batch.offcpu) {
			if (s.stack.empty())
				continue;
			if (s.blocked_ns > INT64_MAX || s.count > INT64_MAX || p.samples.size() >= budget.max_events)
				throw toolkit::Limit("profile sample limit");
			p.samples.push_back({model::symbols(s.stack),
			                     {static_cast<int64_t>(s.blocked_ns), static_cast<int64_t>(s.count)},
			                     {{"comm", s.task.comm}}});
		}
	}
	if (p.samples.empty())
		throw toolkit::Unsupported("no raw stack samples");
	return p.gzip();
}

std::string saved_diagnosis(const ArchiveReader& reader, const pb::FrameEntry& selected,
                            const causality::SolveBudget& budget) {
	const pb::FrameEntry* found = nullptr;
	for (const auto& frame : reader.index().frames()) {
		toolkit::checkpoint(budget);
		if (frame.kind() != pb::DIAGNOSIS || frame.batch_or_object_id() != selected.batch_or_object_id())
			continue;
		if (found)
			throw toolkit::InvalidInput("ambiguous saved diagnosis");
		found = &frame;
	}
	if (!found)
		throw toolkit::Unsupported("no saved diagnosis for this window");
	causality::v1::Diagnosis stored;
	recorder::validation::parse(stored, reader.read(found->ordinal()));
	causality::v1::ImpactReplay envelope;
	if (selected.kind() == pb::IMPACT_REPLAY)
		recorder::validation::parse(envelope, reader.read(selected.ordinal()));
	else
		recorder::validation::parse(*envelope.mutable_window(), reader.read(selected.ordinal()));
	auto& window = envelope.window();
	if (stored.graph_revision() != window.revision() ||
	    stored.target().SerializeAsString() != window.target().SerializeAsString())
		throw toolkit::InvalidInput("saved diagnosis scope mismatch");
	return toolkit::encode({{"schema", "etrace.saved-diagnosis/v1"},
	                        {"provenance_verified", false},
	                        {"archive_id", reader.id()},
	                        {"window_id", selected.batch_or_object_id()},
	                        {"diagnosis", Json::parse(toolkit::proto_json(stored))}},
	                       budget) +
	       "\n";
}

std::string export_data(const ArchiveReader& reader, const Options& o) {
	if (o.format == "pprof") {
		if (o.request.window)
			throw toolkit::InvalidInput("profile samples have no sealed window index");
		return pprof(reader, o.request.budget);
	}
	uint32_t index = 0;
	for (const auto& frame : reader.index().frames()) {
		if (frame.kind() != pb::WINDOW_INPUT && frame.kind() != pb::IMPACT_REPLAY)
			continue;
		if (index++ != o.request.window.value_or(0))
			continue;
		if (o.format == "saved-diagnosis-json")
			return saved_diagnosis(reader, frame, o.request.budget);
		const bool impact = frame.kind() == pb::IMPACT_REPLAY;
		auto bytes = reader.read(frame.ordinal());
		auto result = toolkit::analyze_window(bytes, impact, o.request.budget);
		if (o.format == "diagnosis-json")
			return toolkit::encode(result.at("diagnosis"), o.request.budget) + "\n";
		if ((o.format == "impact-pb" && impact) || (o.format == "window-pb" && !impact))
			return bytes;
		throw toolkit::InvalidInput("format does not match selected window");
	}
	throw toolkit::InvalidInput("window index out of range");
}
}  // namespace

int run(const std::string& name, const std::vector<std::string>& args, std::ostream& out, std::ostream& err) {
	bool parsed = false;
	try {
		auto o = parse(name, args, err);
		parsed = true;
		lifecycle::SignalWatcher signals;
		auto& b = o.request.budget;
		b.deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(o.timeout);
		b.stop = signals.token();
		auto checkpoint = [&] { toolkit::checkpoint(b); };
		Json result;
		if (name == "merge")
			result = toolkit::merge(o.manifest, o.output, b, o.coverage, o.previous);
		else if (name == "compare")
			result = (o.rule_diff ? toolkit::rule_diff : toolkit::compare)(
			        ArchiveReader(o.before, checkpoint), ArchiveReader(o.after, checkpoint), o.request);
		else if (o.kind != "archive")
			result = toolkit::analyze_window(
			        load(o.input, std::min<uint64_t>(o.limits.archive_bytes, b.max_input_bytes), o.fd),
			        o.kind == "impact_pb", b);
		else {
			ArchiveReader reader = o.fd < 0 ? ArchiveReader(o.input, checkpoint, o.limits)
			                                : ArchiveReader(o.fd, checkpoint, o.limits);
			if (name == "inspect")
				result = toolkit::inspect(reader);
			else if (name == "export") {
				if (o.format == "minimized-archive" || o.format == "negative-archive" ||
				    o.format == "reruled-archive") {
					o.derivation.window = o.request.window;
					if (!o.remove_evidence.empty() &&
					    !google::protobuf::json::JsonStringToMessage(load(o.remove_evidence, 65536),
					                                                 &o.derivation.remove.emplace())
					             .ok())
						throw toolkit::InvalidInput("invalid proof event");
					const auto derived =
					        recorder::derive_regression(reader, o.output, o.derivation, b);
					if (!(out
					      << Json{{"archive_id", derived.archive_id},
					              {"status", "PARTIAL"},
					              {"derivation", Json::parse(toolkit::proto_json(derived.lineage))}}
					                 .dump()
					      << '\n'))
						throw Error("cannot write output");
					return o.require_complete ? 5 : 0;
				}
				if (o.format == "redacted-archive" || o.format == "regression-archive") {
					if (o.request.window)
						throw toolkit::InvalidInput(
						        "archive export applies to the entire archive");
					auto digest = o.format == "redacted-archive"
					                      ? recorder::redact(reader, o.output)
					                      : recorder::regression(reader, o.output, b);
					out << Json{{"archive_id", digest}, {"status", "PARTIAL"}}.dump() << '\n';
					return o.require_complete ? 5 : 0;
				}
				auto data = export_data(reader, o);
				checkpoint();
				write_exclusive(o.output, data);
				return 0;
			} else {
				if (!o.target.empty() && !google::protobuf::json::JsonStringToMessage(
				                                  load(o.target, 65536), &o.request.target.emplace())
				                                  .ok())
					throw toolkit::InvalidInput("invalid target");
				if (!o.impact.empty() && !google::protobuf::json::JsonStringToMessage(
				                                  load(o.impact, 65536), &o.request.impact.emplace())
				                                  .ok())
					throw toolkit::InvalidInput("invalid impact filter");
				result = toolkit::analyze(reader, o.request);
			}
		}
		auto data = toolkit::encode(result, b) + "\n";
		if (o.format == "html") {
			data = report::offline_html(result);
			if (data.size() > b.max_result_bytes)
				throw toolkit::Limit("HTML result exceeds byte limit");
		}
		checkpoint();
		if (!o.output.empty() && name != "merge")
			write_exclusive(o.output, data);
		else if (!(out << data))
			throw Error("cannot write output");
		return o.require_complete && result.value("status", "") == "PARTIAL" ? 5 : 0;
	} catch (const flags::HelpRequested&) {
		return 0;
	} catch (const std::exception& e) {
		err << "etrace " << name << ": " << e.what() << '\n';
		if (dynamic_cast<const toolkit::Cancelled*>(&e))
			return 130;
		if (dynamic_cast<const toolkit::Limit*>(&e) || dynamic_cast<const recorder::ArchiveLimit*>(&e))
			return 4;
		if (dynamic_cast<const toolkit::Unsupported*>(&e))
			return 3;
		if (dynamic_cast<const recorder::AccessDenied*>(&e))
			return 3;
		if (dynamic_cast<const std::bad_alloc*>(&e))
			return 4;
		if (!parsed || dynamic_cast<const toolkit::InvalidInput*>(&e) ||
		    dynamic_cast<const recorder::InvalidArchive*>(&e) || dynamic_cast<const wire::InvalidBatch*>(&e))
			return 2;
		return 1;
	}
}
}  // namespace etrace::app::offline
