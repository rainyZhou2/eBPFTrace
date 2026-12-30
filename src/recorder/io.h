#pragma once

#include <cstdint>
#include <filesystem>
#include <string>
#include <string_view>

#include "platform/error.h"

namespace etrace::recorder::io {
namespace fs = std::filesystem;

class MissingFile : public Error {
public:
	using Error::Error;
};

class File {
public:
	File() = default;
	explicit File(int);
	~File();
	File(File&&) noexcept;
	File& operator=(File&&) noexcept;
	File(const File&) = delete;
	File& operator=(const File&) = delete;
	int get() const { return fd_; }
	uint64_t size() const;
	void sync() const;
	void write(std::string_view bytes) const;
	std::string read(uint64_t offset, uint64_t length) const;

private:
	int fd_ = -1;
};

[[noreturn]] void fail(std::string_view operation);
File parent(const fs::path& path);
File open(const fs::path& path, int flags);
File duplicate(int fd);
void sync_dir(const fs::path& dir);
void publish(int dir, const std::string& partial, const std::string& final);
void replace(const fs::path& path, std::string_view bytes);
void remove(const fs::path& path);
std::string digest(std::string_view bytes);
std::string hex(std::string_view bytes);
void put(std::string& out, uint64_t value, size_t width);
uint64_t get(std::string_view bytes, size_t offset, size_t width);
}  // namespace etrace::recorder::io
