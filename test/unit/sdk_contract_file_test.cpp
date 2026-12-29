#include <gtest/gtest.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>
#include <filesystem>
#include <fstream>
#include <nlohmann/json.hpp>
#include <thread>
#include "agent/source/fact_pipeline.h"
#include "agent/source/sdk_socket.h"

namespace etrace::agent {
TEST(SdkContractFile, AdvertisesOnlyLocallyAcceptedTagsAndWithdrawsOnShutdown) {
	char dir[] = "/tmp/etrace-cap-XXXXXX";
	ASSERT_NE(::mkdtemp(dir), nullptr);
	std::string path = std::string(dir) + "/sdk";
	const auto manifest = path + ".capabilities";
	telemetry::Registry registry(false);
	FactPipeline pipeline({.host_id = "host", .job_id = "job"});
	{
		SdkSocket socket(path, "host", pipeline, registry);
		ASSERT_TRUE(std::filesystem::exists(manifest));
		auto value = nlohmann::json::parse(std::ifstream(manifest));
		EXPECT_EQ(value.at("contract_revision"), 0);
		EXPECT_TRUE(value.at("payload_tags").empty());
		causality::v1::ContractCapabilities remote;
		remote.set_contract_revision(2);
		for (auto tag : {32, 33, 34, 35, 36, 37, 38, 999})
			remote.add_payload_tags(tag);
		socket.advertise(remote);
		value = nlohmann::json::parse(std::ifstream(manifest));
		EXPECT_EQ(value.at("contract_revision"), 1);
		EXPECT_EQ(value.at("payload_tags"), nlohmann::json::array({33, 35, 37}));
		socket.advertise({});
		EXPECT_EQ(nlohmann::json::parse(std::ifstream(manifest)).at("contract_revision"), 0);
	}
	EXPECT_FALSE(std::filesystem::exists(manifest));
	std::filesystem::remove_all(dir);
}
TEST(SdkContractFile, KernelCredentialsOwnTheBootProcessAndDeviceScope) {
	char dir[] = "/tmp/etrace-scope-XXXXXX";
	ASSERT_NE(::mkdtemp(dir), nullptr);
	const auto path = std::string(dir) + "/sdk";
	telemetry::Registry registry(false);
	FactPipeline pipeline({.host_id = "host", .job_id = "job"});
	{
		SdkSocket socket(path, "host", pipeline, registry);
		std::jthread thread([&](std::stop_token stop) { socket.run(stop); });
		auto message =
		        R"({"schema_version":1,"provider":"etrace-cupti","id":{"source_instance":"session","sequence":"1"},"stamp":{"domain":"unix","raw_ns":"12","normalized_ns":"12","uncertainty_ns":"0","calibration_epoch":"1"},"resources":[{"kind":"gpu","opaque_id":"Z3B1","generation":"1"}],"activity":{"activity_kind":"coverage_heartbeat","coverage_heartbeat":{"source":"device","epoch":"1"}}})";
		sockaddr_un addr{};
		addr.sun_family = AF_UNIX;
		std::memcpy(addr.sun_path, path.c_str(), path.size() + 1);
		const int fd = ::socket(AF_UNIX, SOCK_DGRAM | SOCK_CLOEXEC, 0);
		ASSERT_GE(fd, 0);
		auto sent = ::sendto(fd, message, std::strlen(message), 0, reinterpret_cast<sockaddr*>(&addr),
		                     sizeof(addr));
		::close(fd);
		ASSERT_GT(sent, 0);
		std::vector<causality::v1::FactBatch> data;
		for (unsigned i = 0; i < 100 && data.empty(); ++i) {
			pipeline.flush({});
			data = pipeline.drain_batches(1000000000);
			if (data.empty())
				std::this_thread::sleep_for(std::chrono::milliseconds(5));
		}
		ASSERT_EQ(data.size(), 1u);
		const auto& fact = data.front().events(0);
		auto& scope = fact.execution_scope();
		EXPECT_EQ(scope.host_tgid(), static_cast<uint32_t>(::getpid()));
		EXPECT_EQ(scope.namespace_tgid(), scope.host_tgid());
		EXPECT_TRUE(causality::stable(scope.process()));
		EXPECT_FALSE(scope.host_boot_id().empty());
		EXPECT_EQ(scope.device().opaque_id(), "gpu");
		EXPECT_TRUE(fact.activity().has_coverage_heartbeat());
	}
	std::filesystem::remove_all(dir);
}
TEST(SdkContractFile, StorageRequiresOptInPinnedProcessAndLocalJob) {
	char dir[] = "/tmp/etrace-storage-XXXXXX";
	ASSERT_NE(::mkdtemp(dir), nullptr);
	const auto path = std::string(dir) + "/sdk";
	for (auto pid : {0, ::getppid(), ::getpid()}) {
		telemetry::Registry registry(false);
		FactPipeline pipeline({.host_id = "host", .job_id = "job"});
		SdkSocket socket(path, "host", pipeline, registry, 0, pid);
		causality::v1::ContractCapabilities remote;
		remote.set_contract_revision(1);
		remote.add_payload_tags(34);
		remote.add_payload_tags(38);
		socket.advertise(remote);
		EXPECT_EQ(nlohmann::json::parse(std::ifstream(path + ".capabilities")).at("payload_tags").size(),
		          pid ? 2u : 0u);
		std::jthread thread([&](std::stop_token stop) { socket.run(stop); });
		const auto event = nlohmann::json::parse(
		        R"({"schema_version":1,"contract_revision":1,"provider":"etrace-storage","capture_ref":"capture-1","job_id":"job","host_id":"host","id":{"source_instance":"storage","sequence":"1"},"stamp":{"domain":"unix","raw_ns":"12","normalized_ns":"12","uncertainty_ns":"0","calibration_epoch":"1"},"storage_io":{"phase":"DEVICE_SERVICE","attempt":1,"request_id":"req","end":{"domain":"unix","raw_ns":"18","normalized_ns":"18","uncertainty_ns":"0","calibration_epoch":"1"}}})");
		sockaddr_un addr{};
		addr.sun_family = AF_UNIX;
		std::memcpy(addr.sun_path, path.c_str(), path.size() + 1);
		auto send = [&](nlohmann::json data) {
			const int fd = ::socket(AF_UNIX, SOCK_DGRAM | SOCK_CLOEXEC, 0);
			ASSERT_GE(fd, 0);
			const auto payload = data.dump();
			auto sent = ::sendto(fd, payload.data(), payload.size(), 0, reinterpret_cast<sockaddr*>(&addr),
			                     sizeof(addr));
			::close(fd);
			ASSERT_GT(sent, 0);
		};
		auto other = event;
		other["host_id"] = "other";
		send(other);
		other = event;
		other["job_id"] = "other";
		send(other);
		other = event;
		other["execution_scope"] = nlohmann::json::object();
		send(other);
		send(event);
		auto& rejected = registry.counter("etrace_agent_sdk_rejected_total");
		auto& received = registry.counter("etrace_agent_sdk_received_total");
		for (unsigned i = 0; i < 100 && rejected.Value() + received.Value() < 4; ++i)
			std::this_thread::sleep_for(std::chrono::milliseconds(5));
		const bool allowed = pid == ::getpid();
		EXPECT_EQ(rejected.Value(), allowed ? 3 : 4);
		EXPECT_EQ(received.Value(), allowed ? 1 : 0);
		ASSERT_TRUE(pipeline.flush({}).ok());
		auto data = pipeline.drain_batches(1000000000);
		ASSERT_EQ(data.size(), allowed ? 1u : 0u);
		if (allowed) {
			EXPECT_EQ(data.front().events(0).capture_ref(), "capture-1");
			const auto& scope = data.front().events(0).execution_scope();
			EXPECT_EQ(scope.host_tgid(), static_cast<uint32_t>(pid));
			EXPECT_TRUE(causality::stable(scope.process()));
			EXPECT_EQ(scope.process().scope(), "host");
		}
	}
	std::filesystem::remove_all(dir);
}
}  // namespace etrace::agent
