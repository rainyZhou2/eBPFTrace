#include <unistd.h>
#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <iostream>
#include <string>
#include <vector>

#include "app/common.h"
#include "app/doctor.h"
#include "app/local_agent.h"
#include "app/offline.h"
#include "app/record.h"
#include "app/replay.h"
#include "app/snapshot.h"
#ifndef ETRACE_LOCAL_ONLY
#include "app/agent.h"
#include "app/causality.h"
#include "app/collector.h"
#include "app/graph_worker.h"
#include "app/migrate.h"
#include "app/query.h"
#endif
#include "platform/config.h"
#include "platform/digest.h"
#include "platform/flags.h"
#include "platform/lifecycle.h"

namespace {

using namespace etrace;

void usage() {
	std::cerr << "usage: etrace <command> [-config path] [-check-config]\n"
	          << "  agent --local     run a private rolling recorder with --config\n"
	          << "  record            capture --pid or --all into --out\n"
	          << "  snapshot          freeze a local recorder's history\n"
	          << "  start-capture     pin a bounded local capture\n"
	          << "  top / status      read a local recorder over --socket\n"
	          << "  inspect           verify --input and list available evidence\n"
	          << "  analyze / report  replay --input offline as JSON or HTML\n"
	          << "  merge / compare   derive a run archive or compare observations\n"
	          << "  export            extract a sealed window or raw profile\n"
	          << "  causality-replay  analyze a recorded window without a backend\n"
#ifndef ETRACE_LOCAL_ONLY
	          << "  agent      run the node agent\n"
	          << "  migrate    apply ClickHouse schema changes once\n"
	          << "  collector  run the ingest collector\n"
	          << "  query      run the query API\n"
	          << "  graph-worker      process durable causality diagnoses\n"
	          << "  causality-push    send a typed fact batch to the collector\n"
#endif
	          << "  doctor     record this host for a while and write a report (no backend needed)\n"
	          << "  version    print version\n";
}

#ifndef ETRACE_LOCAL_ONLY
template <class Config, class Run>
int serve(const std::string& name, const std::vector<std::string>& args, Run run,
          void (*verify)(const Config&) = nullptr) {
	std::string path = "/etc/etrace/" + name + ".yaml";
	flags::FlagSet fs(name, std::cerr);
	fs.string("config", path, "config file path");
	bool check_config = false;
	bool check_storage = false;
	fs.boolean("check-config", check_config, "validate configuration and exit without starting services");
	if (verify)
		fs.boolean("check-storage", check_storage, "verify storage schema without writes");
	std::string expected;
	if (name == "migrate")
		fs.string("config-sha256", expected, "expected SHA-256 of the mounted configuration");
	try {
		fs.parse(args);
	} catch (const flags::HelpRequested&) {
		return 0;
	} catch (const Error&) {
		return 2;
	}
	try {
		const auto data = config::read_file(path);
		if (!expected.empty() && sha256_hex(data) != expected)
			throw Error("migration configuration changed");
		auto cfg = config::parse<Config>(data);
		if (check_config && check_storage)
			throw Error("select only one verification mode");
		if (check_config || check_storage) {
			if (check_storage)
				verify(cfg);
			std::cout << name << (check_storage ? " schema OK\n" : " configuration OK\n");
			return 0;
		}
		lifecycle::SignalWatcher signals;
		run(signals.token(), cfg);
	} catch (const std::exception& e) {
		std::cerr << "etrace " << name << ": " << e.what() << '\n';
		return 1;
	}
	return 0;
}

#endif

int coordinated(const std::vector<std::string>& args) {
	const auto* adapter = std::getenv("ETRACE_SCHEDULER_ADAPTER");
	if (!adapter || adapter[0] != '/' || getuid() != geteuid() || getgid() != getegid()) {
		std::cerr << "etrace record: an absolute ETRACE_SCHEDULER_ADAPTER is required\n";
		return 3;
	}
	std::vector<char*> argv{const_cast<char*>(adapter)};
	for (auto& arg : args)
		argv.push_back(const_cast<char*>(arg.c_str()));
	argv.push_back(nullptr);
	::execv(adapter, argv.data());
	std::perror("etrace record: scheduler adapter");
	return 3;
}

int doctor(const std::vector<std::string>& args) {
	app::doctor::Options o;
	try {
		o = app::doctor::parse_flags(args, std::cerr);
	} catch (const flags::HelpRequested&) {
		return 0;
	} catch (const std::exception& e) {
		std::cerr << "etrace doctor: " << e.what() << '\n';
		return 2;
	}
	try {
		lifecycle::SignalWatcher signals;
		app::doctor::run(signals.token(), o, std::cout, std::cerr);
	} catch (const std::exception& e) {
		std::cerr << "etrace doctor: " << e.what() << '\n';
		return 1;
	}
	return 0;
}

}  // namespace

int main(int argc, char** argv) {
	if (argc < 2) {
		usage();
		return 2;
	}
	std::string name = argv[1];
	std::vector<std::string> args(argv + 2, argv + argc);
	if (name == "version") {
		std::cout << app::version << '\n';
		return 0;
	}
	if (name == "doctor") {
		return doctor(args);
	}
	if (name == "causality-replay") {
		return app::causality_cli::replay(args, std::cout, std::cerr);
	}
	if (name == "agent" && std::ranges::find(args, "--local") != args.end())
		return app::local_agent::run(args, std::cout, std::cerr);
	if (name == "record") {
		if (std::ranges::any_of(args, [](const auto& arg) {
			    return arg == "--cluster-plan" || arg.starts_with("--cluster-plan=");
		    }))
			return coordinated(args);
		return app::record::run(args, std::cout, std::cerr);
	}
	if (name == "snapshot" || name == "start-capture" || name == "status" || name == "top" || name == "cancel" ||
	    name == "capabilities" || name == "get-status" || name == "read-result")
		return app::snapshot::run(name, args, std::cout, std::cerr);
	if (name == "analyze" || name == "inspect" || name == "report" || name == "export" || name == "merge" ||
	    name == "compare")
		return app::offline::run(name, args, std::cout, std::cerr);
#ifndef ETRACE_LOCAL_ONLY
	if (name == "agent") {
		return serve<app::agent::Config>(name, args, app::agent::run);
	}
	if (name == "migrate") {
		return serve<app::migrate::Config>(name, args, app::migrate::run);
	}
	if (name == "collector") {
		return serve<app::collector::Config>(name, args, app::collector::run);
	}
	if (name == "graph-worker") {
		return serve<app::graph_worker::Config>(name, args, app::graph_worker::run);
	}
	if (name == "causality-push") {
		return serve<app::causality_cli::PushConfig>(name, args, app::causality_cli::push);
	}
	if (name == "query") {
		return serve<app::query::Config>(name, args, app::query::run, app::query::verify_storage);
	}
#endif
	usage();
	return 2;
}
