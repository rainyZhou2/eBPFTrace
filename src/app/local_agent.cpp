#include "app/local_agent.h"

#include "app/common.h"
#include "capture/authority_file.h"
#include "capture/session.h"
#include "platform/flags.h"
#include "platform/lifecycle.h"

namespace etrace::app::local_agent {

int run(const std::vector<std::string>& args, std::ostream& out, std::ostream& err) {
	bool local = false, check = false;
	std::string path;
	capture::LocalConfig config;
	try {
		flags::FlagSet fs("agent", err);
		fs.boolean("local", local, "start independent local capture");
		fs.boolean("check-config", check, "check local configuration without loading probes");
		fs.string("config", path, "local YAML file");
		if (!fs.parse(args).empty() || !local || path.empty())
			throw Error("agent --local requires --config");
		config = capture::parse_local(capture::read_authority_file(path, 1 << 20));
	} catch (const flags::HelpRequested&) {
		return 0;
	} catch (const std::exception& e) {
		err << "etrace agent --local: " << e.what() << '\n';
		return 2;
	}
	if (check) {
		out << "agent local configuration OK\n";
		return 0;
	}
	try {
		lifecycle::SignalWatcher signals;
		telemetry::Registry registry;
		auto logger = log::make(err, log::Format::text, log::Level::info);
		capture::local_agent(signals.token(), config, version, {logger, registry, "/proc"});
		return signals.interrupted() ? 130 : 0;
	} catch (const capture::Unavailable& e) {
		err << "etrace agent --local: " << e.what() << '\n';
		return 3;
	} catch (const recorder::ArchiveLimit& e) {
		err << "etrace agent --local: " << e.what() << '\n';
		return 4;
	} catch (const std::exception& e) {
		err << "etrace agent --local: " << e.what() << '\n';
		return 1;
	}
}

}  // namespace etrace::app::local_agent
