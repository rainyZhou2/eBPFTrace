#pragma once

#include <filesystem>
#include <string>
#include <vector>

#include "recorder/archive.h"
#include "recorder/io.h"

namespace etrace::capture {

struct IndexEntry {
	uint64_t ordinal, bytes;
	recorder::pb::FrameKind kind;
};

struct Publication {
	recorder::io::File file;
	std::string digest, next_cursor;
	std::vector<IndexEntry> frames;
};

Publication open_publication(const std::filesystem::path& state, const recorder::pb::CaptureMetadata& scope,
                             const std::string& id, unsigned revision, std::string_view cursor, unsigned limit);
}  // namespace etrace::capture
