#include "app/record.h"

#include <unistd.h>
#include <nlohmann/json.hpp>
#include <sstream>

#include "app/common.h"
#include "app/doctor.h"
#include "capture/authority_file.h"
#include "capture/session.h"
#include "platform/flags.h"
#include "platform/hex.h"
#include "platform/lifecycle.h"
#include "toolkit/run_inventory.h"

namespace etrace::app::record {

int run(const std::vector<std::string>& args, std::ostream& out, std::ostream& err) {
	capture::Request r;
	bool all = false, complete = false;
	std::string required, budget_file, format = "text";
	try {
		flags::FlagSet fs("record", err);
		fs.duration("duration", r.duration, "capture duration (1s to 24h)");
		fs.unsigned32("pid", r.profile.target_pid, "target process");
		fs.boolean("all", all, "profile all processes on the host");
		fs.string("job", r.job, "job attempt ID");
		fs.string("host-budget", budget_file, "private standalone host budget YAML");
		fs.string("out", r.out, "new .etrace archive");
		fs.string("format", format, "text or json capture receipt");
		fs.string("sdk-socket", r.sdk_socket, "private application SDK socket");
		fs.string("require-source", required, "required sources: offcpu,linux,gpu,sdk");
		fs.boolean("require-complete", complete, "exit 5 for partial captures");
		fs.string("run-manifest", r.run_manifest, "expected run inventory");
		fs.integer("rank", r.rank, "rank in the run inventory");
		fs.duration("min-block", r.profile.min_block, "minimum wait duration");
		fs.duration("slow", r.profile.slow_event, "minimum individual wait event duration");
		r.profile.slow_event = 20ms;
		if (!fs.parse(args).empty() || (format != "text" && format != "json") ||
		    all == (r.profile.target_pid != 0) || r.profile.target_pid > INT32_MAX || r.duration < 1s ||
		    r.duration > 24h || r.out.empty() || r.profile.slow_event < r.profile.min_block ||
		    r.run_manifest.empty() != (r.rank == -1) || r.rank < -1 ||
		    (all && (!r.sdk_socket.empty() || r.rank >= 0)))
			throw Error("record requires --pid or --all, --out, valid duration and paired manifest/rank");
		if (!budget_file.empty())
			r.host_budget = capture::standalone_budget(capture::read_authority_file(budget_file, 65536));
		r.profile.gpu.min_wait = r.profile.min_block;
		std::istringstream names(required);
		for (std::string name; std::getline(names, name, ',');) {
			if (name == "linux" || name == "etrace-linux")
				r.require_linux = true;
			else if (name == "gpu")
				r.require_gpu = true;
			else if (name == "sdk") {
				if (r.sdk_socket.empty())
					throw Error("required sdk source needs --sdk-socket");
			} else if (name != "offcpu")
				throw Error("unknown required source");
		}
		if (all && (r.require_linux || r.require_gpu))
			throw Error("required Linux or GPU events need a positive PID");
		if (all) {
			r.profile.gpu.enabled = false;
			r.profile.gpu.launches = false;
		}
		char host[256]{};
		if (::gethostname(host, sizeof host - 1) || !host[0])
			throw Error("cannot identify host");
		r.host = host;
		if (r.rank >= 0) {
			auto run = toolkit::read_inventory(r.run_manifest);
			run.at(r.rank);
			if (!r.job.empty() && r.job != run.job_id)
				throw Error("job attempt conflicts with inventory");
			r.tenant = run.tenant;
			r.job = run.job_id;
		}
		if (r.job.empty())
			r.job = "capture-" + random_hex(12);
		r.version = version;
		r.profile.validate();
		etrace::agent::FactOptions facts;
		facts.job_id = r.job;
		facts.target_pid = r.profile.target_pid;
		facts.sdk_socket = r.sdk_socket;
		if (!r.sdk_socket.empty())
			facts.sdk_peer_pid = facts.target_pid;
		facts.validate();
	} catch (const flags::HelpRequested&) {
		return 0;
	} catch (const std::exception& e) {
		err << "etrace record: " << e.what() << '\n';
		return 2;
	}
	try {
		lifecycle::SignalWatcher signals;
		telemetry::Registry registry(false);
		etrace::agent::Deps deps{log::make(err, log::Format::text, log::Level::warn), registry, "/proc"};
		auto chain = doctor::processors({}, deps);
		auto result = capture::record(signals.token(), r, deps, chain);
		const auto* status = result.partial ? "PARTIAL" : "COMPLETE";
		if (format == "json")
			out << nlohmann::json{{"schema", "etrace.record/v1"},
			                      {"path", r.out},
			                      {"archive_id", result.digest},
			                      {"status", status},
			                      {"job_id", r.job},
			                      {"interrupted", signals.token().stop_requested()}}
			                .dump()
			    << '\n';
		else
			out << r.out << " sha256=" << result.digest << ' ' << status << '\n';
		if (!out)
			throw Error("cannot write capture receipt");
		if (signals.token().stop_requested())
			return 130;
		return complete && result.partial ? 5 : 0;
	} catch (const capture::Unavailable& e) {
		err << "etrace record: " << e.what() << '\n';
		return 3;
	} catch (const recorder::AccessDenied& e) {
		err << "etrace record: " << e.what() << '\n';
		return 3;
	} catch (const recorder::ArchiveLimit& e) {
		err << "etrace record: " << e.what() << '\n';
		return 4;
	} catch (const std::exception& e) {
		err << "etrace record: " << e.what() << '\n';
		return 1;
	}
}
}  // namespace etrace::app::record
