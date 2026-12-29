#pragma once

#include <map>
#include <memory>
#include <stop_token>
#include <string>

#include "causality/v1/service.pb.h"
#include "core/causality/contracts.h"
#include "platform/telemetry.h"

namespace etrace::agent {

// Each socket belongs to one job and accepts only local jobs running as the agent UID.
class SdkSocket {
public:
	SdkSocket(std::string path, std::string host, causality::IEventSink& sink, telemetry::Registry& reg,
	          uint32_t coverage_pid = 0, uint32_t storage_pid = 0);
	~SdkSocket();
	SdkSocket(const SdkSocket&) = delete;
	SdkSocket& operator=(const SdkSocket&) = delete;
	void run(std::stop_token stop);
	void advertise(const causality::v1::ContractCapabilities& remote);

private:
	struct Peer;
	std::map<int, std::unique_ptr<Peer>> peers_;
	std::string boot_;
	bool process(std::string_view bytes, int pid);
	bool assign_scope(causality::v1::Event& event, int pid);
	std::string path_;
	std::string host_;
	std::string advertised_;
	causality::IEventSink& sink_;
	prometheus::Counter& rejected_;
	prometheus::Counter& received_;
	int fd_ = -1;
	int lock_ = -1;
	uint32_t coverage_pid_;
	uint32_t storage_pid_;
	std::unique_ptr<Peer> storage_peer_;
	int pid_fd_ = -1;
};

}  // namespace etrace::agent
