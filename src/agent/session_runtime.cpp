#include "agent/control_server.h"

#include <sys/stat.h>
#include <unistd.h>
#include <condition_variable>
#include <filesystem>
#include <thread>
#include "platform/hex.h"

#include "agent/exporter/grpc.h"
#include "agent/fact_runtime.h"

namespace etrace::agent {
namespace {
std::string session_spool(const SessionOptions& options, const std::string& root) {
	if (!options.lease)
		return root;
	if (!is_lower_hex(options.partition, 64))
		throw Error("invalid binding partition");
	const auto dir = std::filesystem::path(root) / ("binding-" + options.partition);
	if (::mkdir(dir.c_str(), 0700) != 0 && errno != EEXIST)
		throw Error("cannot create binding spool");
	struct stat info{};
	if (::lstat(dir.c_str(), &info) || !S_ISDIR(info.st_mode) || info.st_uid != ::geteuid() ||
	    (info.st_mode & 0077))
		throw Error("unsafe binding spool");
	return dir.string();
}

class FactRuntimeSession final : public DynamicSession {
public:
	FactRuntimeSession(const SessionOptions& opts, const grpcexp::Options& transport, const std::string& host,
	                   const std::string& spool_dir, int64_t max_bytes, const backoff::Policy& retry, Deps deps,
	                   std::unique_ptr<policy::ActivationPermit> permit)
	    : lease_(opts.lease),
	      runtime_(opts, std::make_unique<grpcexp::Exporter>(transport), host, session_spool(opts, spool_dir),
	               max_bytes, retry, {deps.log, metrics_, deps.proc_root}, nullptr,
	               lease_ ? ProcessCheck{[lease = lease_] { return lease->active(); }} : ProcessCheck{},
	               opts.probe_pool, std::move(permit)),
	      log_(deps.log) {
		try {
			launch(&FactRuntime::collect);
			launch(&FactRuntime::ship);
			if (!opts.sdk_socket.empty())
				launch(&FactRuntime::receive);
			if (!opts.trusted_stall_socket.empty())
				launch(&FactRuntime::receive_stalls);
			if (opts.adaptive)
				launch(&FactRuntime::control);
		} catch (...) {
			stop();
			throw;
		}
	}

	~FactRuntimeSession() override { stop(); }
	uint64_t backlog_bytes() const override { return runtime_.spool_bytes(); }
	bool healthy() const override { return !stop_.stop_requested() && runtime_.source_healthy(); }
	bool ready() const override { return healthy() && !runtime_.saturated(); }

	void stop() noexcept override {
		if (stopped_.exchange(true))
			return;
		if (lease_)
			lease_->revoke();
		stop_.request_stop();
		threads_.clear();
		try {
			runtime_.finish();
			if (lease_ && runtime_.spool_bytes()) {
				std::stop_source drain;
				std::jthread timeout([&drain](std::stop_token stop) {
					std::mutex mutex;
					std::condition_variable_any timer;
					std::unique_lock lock(mutex);
					timer.wait_for(lock, stop, 1s, [] { return false; });
					if (!stop.stop_requested())
						drain.request_stop();
				});
				runtime_.drain(drain.get_token());
			}
		} catch (...) {
			log_.error("dynamic session final flush failed", {{"retained_bytes", runtime_.spool_bytes()}});
		}
	}

private:
	void launch(void (FactRuntime::*task)(std::stop_token)) {
		threads_.emplace_back([this, task] {
			try {
				(runtime_.*task)(stop_.get_token());
			} catch (...) {
				stop_.request_stop();
				log_.error("dynamic session worker failed");
			}
		});
	}
	telemetry::Registry metrics_{false};
	std::shared_ptr<BindingLease> lease_;
	FactRuntime runtime_;
	log::Logger log_;
	std::stop_source stop_;
	std::vector<std::jthread> threads_;
	std::atomic<bool> stopped_{false};
};
}  // namespace

SessionFactory ControlServer::make_runtime_factory(grpcexp::Options transport, std::string host, std::string spool_dir,
                                                   int64_t max_bytes, backoff::Policy retry, Deps deps,
                                                   PermitFactory permits) {
	return [=](const SessionOptions& opts) -> std::unique_ptr<DynamicSession> {
		return std::make_unique<FactRuntimeSession>(opts, transport, host, spool_dir, max_bytes, retry, deps,
		                                            permits ? permits(opts) : nullptr);
	};
}

}  // namespace etrace::agent
