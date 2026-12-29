#include <cstdio>
#include <iostream>
#include <string>
#include <vector>

#include "app/agent.h"
#include "app/causality.h"
#include "app/collector.h"
#include "app/common.h"
#include "app/doctor.h"
#include "app/graph_worker.h"
#include "app/migrate.h"
#include "app/query.h"
#include "platform/config.h"
#include "platform/digest.h"
#include "platform/flags.h"
#include "platform/lifecycle.h"

namespace {

using namespace etrace;

void usage() {
	std::cerr << "usage: etrace <command> [-config path] [-check-config]\n"
	          << "  agent      run the node agent\n"
	          << "  migrate    apply ClickHouse schema changes once\n"
	          << "  collector  run the ingest collector\n"
	          << "  query      run the query API\n"
	          << "  graph-worker      process durable causality diagnoses\n"
	          << "  causality-replay  analyze a recorded window without a backend\n"
	          << "  causality-push    send a typed fact batch to the collector\n"
	          << "  doctor     record this host for a while and write a report (no backend needed)\n"
	          << "  version    print version\n";
}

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
	if (name == "causality-replay") {
		return app::causality_cli::replay(args, std::cout, std::cerr);
	}
	if (name == "causality-push") {
		return serve<app::causality_cli::PushConfig>(name, args, app::causality_cli::push);
	}
	if (name == "query") {
		return serve<app::query::Config>(name, args, app::query::run, app::query::verify_storage);
	}
	usage();
	return 2;
}
