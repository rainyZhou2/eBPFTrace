#include "agent/control_server.h"

#include <thread>

#include "agent/fact_runtime.h"

namespace etrace::agent {
namespace {
class FactRuntimeSession final : public DynamicSession {
public:
	FactRuntimeSession(const FactOptions& opts, const grpcexp::Options& transport, const std::string& host,
	                   const std::string& spool_dir, int64_t max_bytes, const backoff::Policy& retry, Deps deps)
	    : runtime_(opts, transport, host, spool_dir, max_bytes, retry, {deps.log, metrics_, deps.proc_root}),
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
	bool healthy() const override { return !stop_.stop_requested(); }
	bool ready() const override { return healthy() && !runtime_.saturated(); }

	void stop() noexcept override {
		if (stopped_.exchange(true))
			return;
		stop_.request_stop();
		threads_.clear();
		try {
			runtime_.finish();
		} catch (...) {
			log_.error("dynamic session final flush failed");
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
	FactRuntime runtime_;
	log::Logger log_;
	std::stop_source stop_;
	std::vector<std::jthread> threads_;
	std::atomic<bool> stopped_{false};
};
}  // namespace

SessionFactory ControlServer::make_runtime_factory(grpcexp::Options transport, std::string host, std::string spool_dir,
                                                   int64_t max_bytes, backoff::Policy retry, Deps deps) {
	return [=](const FactOptions& opts) -> std::unique_ptr<DynamicSession> {
		return std::make_unique<FactRuntimeSession>(opts, transport, host, spool_dir, max_bytes, retry, deps);
	};
}

}  // namespace etrace::agent
