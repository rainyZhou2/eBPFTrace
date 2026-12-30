#pragma once

#include <cstdint>
#include <filesystem>
#include <functional>
#include <string>
#include <vector>

#include "etrace/archive/v1/history.pb.h"
#include "recorder/io.h"

namespace etrace::recorder::internal {
using Key = std::tuple<std::string, std::string, std::string, std::string>;
struct Segment {
	std::string id, boot, process, run, session, scope;
	int64_t start = 0, end = 0;
	uint64_t bytes = 0, first_seq = 0, last_seq = 0;
	std::vector<Key> keys;
	void remember(const Record& record, uint64_t committed);
};

inline constexpr uint64_t commit_bytes = 48;
using Visitor = std::function<void(const Record&, uint64_t)>;
Key key(const Record&);
std::string revision_uuid(const std::string& parent_digest);
std::string encode(const google::protobuf::Message&);
void load(const std::filesystem::path&, google::protobuf::Message&, uint64_t max_bytes);
void commit(const std::filesystem::path&, uint64_t offset, std::string_view encoded);
uint64_t scan(const std::filesystem::path&, uint64_t max_bytes, bool active, const Visitor&);
}  // namespace etrace::recorder::internal
