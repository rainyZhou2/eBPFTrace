#include "app/snapshot.h"

#include <fcntl.h>
#include <unistd.h>

#include <algorithm>

#include "capture/control.h"
#include "platform/flags.h"
#include "platform/hex.h"
#include "platform/lifecycle.h"
#include "platform/sync.h"

namespace etrace::app::snapshot {
namespace {
using namespace std::chrono;
namespace io = recorder::io;
using json = nlohmann::json;

struct RemoteFailure : Error {
	explicit RemoteFailure(const json& response)
	    : Error(response.value("error", "control operation failed")), code(response.at("code").get<int>()) {}
	int code;
};

bool save(const std::string& output, const io::File& fd, const std::string& job, const std::string& generation,
          const std::string& id, std::stop_token stop) {
	auto check = [&] {
		if (stop.stop_requested())
			throw Error("snapshot interrupted");
	};
	recorder::ArchiveReader reader(fd.get(), check);
	const auto& meta = reader.metadata();
	if (meta.job_id() != job || meta.process_generation() != generation || meta.incident_id() != id ||
	    meta.revision() != 1)
		throw Error("snapshot identity mismatch");
	const auto target = std::filesystem::path(output);
	auto parent = io::parent(target);
	const auto name = target.filename().string();
	const auto partial = name + "." + random_hex(8) + ".partial";
	io::File dest(
	        ::openat(parent.get(), partial.c_str(), O_EXCL | O_CREAT | O_WRONLY | O_NOFOLLOW | O_CLOEXEC, 0600));
	try {
		const auto length = fd.size();
		for (uint64_t offset = 0; offset < length; offset += 1 << 20) {
			check();
			dest.write(fd.read(offset, std::min<uint64_t>(1 << 20, length - offset)));
		}
		dest.sync();
		io::File copy(::openat(parent.get(), partial.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW));
		if (recorder::ArchiveReader(copy.get(), check).id() != reader.id())
			throw Error("snapshot readback failed");
		io::publish(parent.get(), partial, name);
	} catch (...) {
		if (::unlinkat(parent.get(), partial.c_str(), 0) && errno != ENOENT)
			io::fail("remove partial snapshot");
		throw;
	}
	return meta.interrupted() || !meta.gaps().empty() || !meta.missing_sources().empty() || meta.profile_only();
}

}  // namespace

int run(const std::string& name, const std::vector<std::string>& args, std::ostream& out, std::ostream& err) {
	std::string socket, output, format = "json", incident, id, job, profile = "baseline";
	uint32_t budget = 0;
	Duration before = 120s, after = 15s, interval = 2s, timeout = 30s;
	bool once = false, complete = false;
	const bool export_file = name == "snapshot" || name == "read-result";
	try {
		flags::FlagSet fs(name, err);
		fs.string("socket", socket, "authorized local control socket");
		fs.string("job", job, "require this job attempt");
		fs.string("request-id", id, "idempotent request identifier");
		fs.string("format", format, "json or text");
		if (name == "snapshot") {
			fs.duration("before", before, "history before the trigger");
			fs.duration("after", after, "duration after the trigger");
		}
		if (name == "start-capture") {
			fs.duration("ttl", after, "duration of baseline recording");
			fs.string("profile", profile, "authorized profile (baseline)");
			fs.unsigned32("events-per-second", budget, "maximum accepted baseline event rate");
		}
		if (export_file) {
			fs.string("out", output, "new .etrace archive");
			fs.duration("timeout", timeout, "maximum wait after collection");
			fs.boolean("require-complete", complete, "exit 5 on partial archive");
		}
		if (name == "cancel" || name == "read-result" || name == "status" || name == "get-status")
			fs.string("incident-id", incident, "snapshot id");
		if (name == "top") {
			fs.duration("interval", interval, "refresh period");
			fs.boolean("once", once, "print one summary");
			format = "text";
		}
		if (!fs.parse(args).empty() || socket.empty() || socket.front() != '/' ||
		    (format != "json" && format != "text") || (export_file && output.empty()) || before < 0s ||
		    before > 24h || before % 1ms != 0s || after < 0s || after > 300s || after % 1ms != 0s ||
		    interval < 100ms || interval > 1h || timeout < 1s || timeout > 1h ||
		    (name == "read-result" && incident.empty()) || id.size() > 128)
			throw Error("invalid control socket, file, format or interval");
	} catch (const flags::HelpRequested&) {
		return 0;
	} catch (const std::exception& e) {
		err << "etrace " << name << ": " << e.what() << '\n';
		return 2;
	}
	lifecycle::SignalWatcher signals;
	const auto stop = signals.token();
	try {
		if (export_file && std::filesystem::exists(output))
			throw Error("output already exists");
		if (id.empty())
			id = random_hex(16);
		json body = {{"version", 1}, {"request_id", id}};
		auto send = [&](const std::string& op) {
			body["op"] = op;
			auto response = capture::request(stop, socket, body);
			if (response.body.at("code") != 0)
				throw RemoteFailure(response.body);
			return response;
		};
		const auto caps = send("capabilities").body;
		if (!job.empty() && caps.at("job") != job)
			throw RemoteFailure({{"code", 3}, {"error", "local job mismatch"}});
		for (const auto field : {"job", "capture_id", "generation"})
			body[field] = caps.at(field);
		if (name == "capabilities") {
			out << caps.dump() << '\n';
			return 0;
		}
		if (name == "start-capture") {
			body["ttl_ms"] = duration_cast<milliseconds>(after).count();
			body["profile"] = profile;
			body["events_per_second"] =
			        budget ? budget : caps.at("effective_limits").at("events_per_second").get<uint32_t>();
		}
		if (name == "snapshot") {
			body["before_ms"] = duration_cast<milliseconds>(before).count();
			body["after_ms"] = duration_cast<milliseconds>(after).count();
			incident = send(name).body.at("incident_id").get<std::string>();
			body.erase("before_ms");
			body.erase("after_ms");
			err << "incident_id=" << incident << '\n';
		}
		if (!incident.empty())
			body["incident_id"] = incident;
		if (export_file) {
			auto deadline = steady_clock::now() + timeout + (name == "snapshot" ? after : 0s);
			if (name == "snapshot" && !sleep_for(stop, after))
				return 130;
			do {
				auto result = send("read-result");
				if (result.body.at("state") == "published") {
					bool partial = save(output, result.file, body.at("job"), body.at("generation"),
					                    incident, stop);
					if (format == "json")
						out << json{{"incident_id", incident},
						            {"path", output},
						            {"partial", partial}}
						                .dump()
						    << '\n';
					else
						out << output << ' ' << (partial ? "PARTIAL" : "COMPLETE") << '\n';
					return complete && partial ? 5 : 0;
				}
			} while (steady_clock::now() < deadline && sleep_for(stop, 200ms));
			throw recorder::ArchiveLimit("incident publication timeout");
		}
		do {
			auto reply = send(name).body;
			if (name == "top" && format == "text") {
				out << "TID\tCOMM\tBLOCKED_NS\tCOUNT\n";
				for (const auto& row : reply.at("top"))
					out << row.at("tid") << '\t' << row.at("comm").dump() << '\t'
					    << row.at("blocked_ns").get<std::string>() << '\t'
					    << row.at("count").get<std::string>() << '\n';
			} else
				out << reply.dump(format == "text" ? 2 : -1) << '\n';
			out.flush();
			if (!out)
				throw Error("write status failed");
		} while (name == "top" && format == "text" && !once && sleep_for(stop, interval));
		return stop.stop_requested() ? 130 : 0;
	} catch (const RemoteFailure& e) {
		err << "etrace " << name << ": " << e.what() << '\n';
		return e.code >= 1 && e.code <= 5 ? e.code : 1;
	} catch (const recorder::ArchiveLimit& e) {
		err << "etrace " << name << ": " << e.what() << '\n';
		return stop.stop_requested() ? 130 : 4;
	} catch (const std::exception& e) {
		err << "etrace " << name << ": " << e.what() << '\n';
		return stop.stop_requested() ? 130 : 1;
	}
}

}  // namespace etrace::app::snapshot
