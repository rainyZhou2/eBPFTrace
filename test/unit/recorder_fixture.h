#pragma once

#include <gtest/gtest.h>

#include <fcntl.h>

#include "etrace/v1/ingest.pb.h"
#include "platform/hex.h"
#include "recorder/archive.h"
#include "recorder/io.h"

namespace etrace::recorder::test {
namespace fs = std::filesystem;

class RecorderFixture : public ::testing::Test {
public:
	fs::path dir = fs::temp_directory_path() / ("etrace-test-" + random_hex(12));
	fs::path path = dir / "test.etrace";
	pb::CaptureMetadata meta;
	void SetUp() override {
		ASSERT_TRUE(fs::create_directory(dir));
		fs::permissions(dir, fs::perms::owner_all);
		meta.set_tenant("lab");
		meta.set_job_id("train-42.1");
		meta.set_run_id("run");
		meta.set_session_id("session");
		meta.set_host_id("node-a");
		meta.set_boot_id("boot-id");
		meta.set_process_generation("12345-42");
	}
	void TearDown() override { fs::remove_all(dir); }
	static std::string batch(const std::string& id, size_t size = 0) {
		v1::Batch b;
		b.set_id(id);
		b.set_evidence_job("train-42.1");
		b.mutable_resource()->set_agent_id(std::string(size, 'x'));
		return b.SerializeAsString();
	}
	static std::string contents(const fs::path& name) {
		auto file = io::open(name, O_RDONLY);
		return file.read(0, file.size());
	}
};
}  // namespace etrace::recorder::test
