#include <gtest/gtest.h>
#include <filesystem>
#include <fstream>
#include <nlohmann/json.hpp>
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
}  // namespace etrace::agent
