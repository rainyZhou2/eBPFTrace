#pragma once

#include <map>
#include <memory>
#include <stop_token>
#include <string>

#include "agent/source/sdk_streams.h"
#include "causality/v1/service.pb.h"
#include "core/causality/contracts.h"
#include "platform/telemetry.h"

namespace etrace::agent {

class SdkSocket {
public:
	SdkSocket(std::string path, std::string host, causality::IEventSink& sink, telemetry::Registry& reg,
	          uint32_t coverage_pid = 0, uint32_t storage_pid = 0, uint32_t peer_pid = 0, std::string job = {});
	~SdkSocket();
	SdkSocket(const SdkSocket&) = delete;
	SdkSocket& operator=(const SdkSocket&) = delete;
	static constexpr uint32_t max_receive_batch = 16;
	void run(std::stop_token stop, uint32_t batch = 1);
	void advertise(const causality::v1::ContractCapabilities& remote);

private:
	struct Peer;
	bool pulse(std::string_view bytes, int pid);
	void gap(const StreamLoss& loss);
	SdkStreams streams_;
	std::string job_, gap_source_;
	std::map<int, std::unique_ptr<Peer>> peers_;
	std::string boot_;
	bool process(std::string_view bytes, int pid);
	bool deliver(causality::v1::Event event, int pid);
	bool assign_scope(causality::v1::Event& event, int pid);
	std::string path_;
	std::string host_;
	std::string advertised_;
	causality::IEventSink& sink_;
	prometheus::Counter& rejected_;
	prometheus::Counter& received_;
	prometheus::Counter &stream_gaps_, &stream_closed_, &stream_empty_;
	int fd_ = -1;
	int lock_ = -1;
	uint32_t coverage_pid_;
	uint32_t storage_pid_;
	std::unique_ptr<Peer> storage_peer_;
	uint32_t peer_pid_ = 0;
	uint32_t peer_uid_ = 0;
	uint32_t peer_gid_ = 0;
	int pid_fd_ = -1;
};

}  // namespace etrace::agent
