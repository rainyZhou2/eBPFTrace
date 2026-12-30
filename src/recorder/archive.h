#pragma once

#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "etrace/archive/v1/archive.pb.h"
#include "platform/error.h"

namespace etrace::recorder {
namespace pb = ::etrace::archive::v1;

class AccessDenied : public Error {
public:
	using Error::Error;
};
class InvalidArchive : public Error {
public:
	using Error::Error;
};
class ArchiveLimit : public Error {
public:
	using Error::Error;
};

struct ReaderLimits {
	uint64_t archive_bytes = 4ULL << 30;
	uint64_t index_bytes = 8 << 20;
	uint64_t frames = 65536;
	uint64_t frame_bytes = 8 << 20;
	uint64_t window_bytes = 32 << 20;
	uint64_t events = 50000;
};

class ArchiveReader {
public:
	using Checkpoint = std::function<void()>;
	explicit ArchiveReader(const std::filesystem::path&, Checkpoint = {}, ReaderLimits = {});
	explicit ArchiveReader(const std::string&, Checkpoint = {}, ReaderLimits = {});
	explicit ArchiveReader(const char*, Checkpoint = {}, ReaderLimits = {});
	explicit ArchiveReader(int readonly_fd, Checkpoint = {}, ReaderLimits = {});
	// The caller keeps the buffer alive and immutable until the reader is destroyed.
	explicit ArchiveReader(std::span<const char> borrowed, Checkpoint = {}, ReaderLimits = {});
	~ArchiveReader();
	ArchiveReader(ArchiveReader&&) noexcept;
	ArchiveReader& operator=(ArchiveReader&&) noexcept;
	ArchiveReader(const ArchiveReader&) = delete;
	ArchiveReader& operator=(const ArchiveReader&) = delete;

	const pb::CaptureMetadata& metadata() const;
	const pb::ArchiveIndex& index() const;
	const std::string& id() const;
	const std::vector<uint16_t>& unknown_kinds() const;
	std::string followup() const;
	std::string read(uint64_t ordinal) const;

private:
	struct Impl;
	std::unique_ptr<Impl> impl_;
};

class ArchiveWriter {
public:
	using BeforeWrite = std::function<void(uint64_t)>;
	ArchiveWriter(const std::filesystem::path&, pb::CaptureMetadata, ReaderLimits = {}, BeforeWrite = {});
	~ArchiveWriter();
	ArchiveWriter(const ArchiveWriter&) = delete;
	ArchiveWriter& operator=(const ArchiveWriter&) = delete;

	pb::CaptureMetadata& metadata();
	pb::FrameEntry last_entry() const;
	void append(pb::FrameKind kind, std::string_view bytes, const std::string& id,
	            const std::string& stream = "local", uint64_t generation = 1);
	void append(const pb::FrameEntry&, std::string_view bytes);
	std::string finish();

private:
	struct Impl;
	std::unique_ptr<Impl> impl_;
};
}  // namespace etrace::recorder
