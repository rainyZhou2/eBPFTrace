#include "recorder/io.h"

#include <fcntl.h>
#include <openssl/sha.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
#include <cstdio>
#include <system_error>
#include <utility>

#include "platform/hex.h"
#include "recorder/archive.h"

namespace etrace::recorder::io {

[[noreturn]] void fail(std::string_view operation) {
	const auto error = std::error_code(errno, std::generic_category());
	if (error == std::errc::no_such_file_or_directory)
		throw MissingFile("recorder " + std::string(operation) + ": " + error.message());
	if (error == std::errc::permission_denied || error == std::errc::operation_not_permitted)
		throw AccessDenied("recorder " + std::string(operation) + ": " + error.message());
	if (error == std::errc::too_many_symbolic_link_levels || error == std::errc::not_a_directory)
		throw InvalidArchive("unsafe archive path");
	throw Error("recorder " + std::string(operation) + ": " + error.message());
}

File::File(int fd) : fd_(fd) {
	if (fd < 0)
		fail("open");
}
File::~File() {
	if (fd_ >= 0)
		::close(fd_);
}
File::File(File&& other) noexcept : fd_(std::exchange(other.fd_, -1)) {}
File& File::operator=(File&& other) noexcept {
	std::swap(fd_, other.fd_);
	return *this;
}
uint64_t File::size() const {
	struct stat st{};
	if (::fstat(fd_, &st))
		fail("fstat");
	if (!S_ISREG(st.st_mode) || st.st_size < 0)
		throw InvalidArchive("expected a regular file");
	return static_cast<uint64_t>(st.st_size);
}
void File::sync() const {
	if (::fsync(fd_))
		fail("fsync");
}
void File::write(std::string_view bytes) const {
	while (!bytes.empty()) {
		auto n = ::write(fd_, bytes.data(), bytes.size());
		if (n < 0 && errno == EINTR)
			continue;
		if (n <= 0)
			fail("write");
		bytes.remove_prefix(static_cast<size_t>(n));
	}
}
std::string File::read(uint64_t offset, uint64_t length) const {
	std::string bytes(length, '\0');
	size_t pos = 0;
	while (pos < length) {
		auto n = ::pread(fd_, bytes.data() + pos, length - pos, static_cast<off_t>(offset + pos));
		if (n < 0 && errno == EINTR)
			continue;
		if (n < 0)
			fail("pread");
		if (n == 0)
			throw InvalidArchive("truncated input");
		pos += static_cast<size_t>(n);
	}
	return bytes;
}

File parent(const fs::path& path) {
	if (path.filename().empty() || path.filename() == "." || path.filename() == ".." ||
	    path.native().find('\0') != std::string::npos)
		throw InvalidArchive("invalid file name");
	constexpr int flags = O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW | O_RDONLY;
	File dir(::open(path.is_absolute() ? "/" : ".", flags));
	for (const auto& item : path.relative_path().parent_path()) {
		if (item == "..")
			throw InvalidArchive("parent traversal not allowed");
		if (item != ".")
			dir = File(::openat(dir.get(), item.c_str(), flags));
	}
	return dir;
}
File open(const fs::path& path, int flags) {
	auto dir = parent(path);
	return File(::openat(dir.get(), path.filename().c_str(), flags | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK, 0600));
}
File duplicate(int fd) {
	if (fd < 0 || (::fcntl(fd, F_GETFL) & O_ACCMODE) != O_RDONLY)
		throw InvalidArchive("expected a read-only descriptor");
	return File(::fcntl(fd, F_DUPFD_CLOEXEC, 0));
}
void sync_dir(const fs::path& dir) {
	parent(dir / ".sync").sync();
}
void publish(int dir, const std::string& partial, const std::string& final) {
#ifdef __linux__
	if (::renameat2(dir, partial.c_str(), dir, final.c_str(), RENAME_NOREPLACE))
		fail("exclusive rename");
#else
	if (::linkat(dir, partial.c_str(), dir, final.c_str(), 0))
		fail("exclusive link");
	if (::unlinkat(dir, partial.c_str(), 0))
		fail("remove temporary file");
#endif
	if (::fsync(dir))
		fail("sync directory");
}
void replace(const fs::path& path, std::string_view bytes) {
	auto dir = parent(path);
	const auto name = path.filename().string();
	const auto tmp = name + ".tmp";
	File file(::openat(dir.get(), tmp.c_str(), O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC | O_NOFOLLOW, 0600));
	try {
		file.write(bytes);
		file.sync();
	} catch (...) {
		if (::unlinkat(dir.get(), tmp.c_str(), 0))
			fail("temporary cleanup");
		throw;
	}
	if (::renameat(dir.get(), tmp.c_str(), dir.get(), name.c_str()))
		fail("commit");
	dir.sync();
}
void remove(const fs::path& path) {
	auto dir = parent(path);
	if (::unlinkat(dir.get(), path.filename().c_str(), 0))
		fail("remove");
	dir.sync();
}
std::string digest(std::string_view bytes) {
	std::string result(SHA256_DIGEST_LENGTH, '\0');
	if (!SHA256(reinterpret_cast<const unsigned char*>(bytes.data()), bytes.size(),
	            reinterpret_cast<unsigned char*>(result.data())))
		throw Error("SHA256 failure");
	return result;
}
std::string hex(std::string_view bytes) {
	return hex_encode({reinterpret_cast<const uint8_t*>(bytes.data()), bytes.size()});
}
void put(std::string& out, uint64_t value, size_t width) {
	for (size_t i = 0; i < width; ++i) {
		out.push_back(static_cast<char>(value & 255));
		value >>= 8;
	}
}
uint64_t get(std::string_view bytes, size_t offset, size_t width) {
	if (width > 8 || offset > bytes.size() || width > bytes.size() - offset)
		throw InvalidArchive("truncated integer");
	uint64_t result = 0;
	for (size_t i = 0; i < width; ++i)
		result |= uint64_t(static_cast<unsigned char>(bytes[offset + i])) << (8 * i);
	return result;
}
}  // namespace etrace::recorder::io
