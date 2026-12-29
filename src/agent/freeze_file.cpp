#include "agent/freeze_file.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
#include <filesystem>

namespace etrace::agent {
namespace {
constexpr auto name = "cai-freeze.sentinel";

class Descriptor {
public:
	explicit Descriptor(int fd) : fd_(fd) {}
	Descriptor(const Descriptor&) = delete;
	Descriptor& operator=(const Descriptor&) = delete;
	~Descriptor() {
		if (fd_ >= 0)
			::close(fd_);
	}
	int get() const { return fd_; }

private:
	int fd_;
};

bool safe_file(const struct stat& info) {
	return S_ISREG(info.st_mode) && info.st_nlink == 1 && !(info.st_mode & 0022) &&
	       (info.st_uid == ::geteuid() || info.st_uid == 0);
}
}  // namespace

std::string freeze_path(const std::string& spool_dir) {
	return (std::filesystem::path(spool_dir) / name).lexically_normal().string();
}

FreezeState freeze_state(const std::string& path) {
	if (path.empty())
		return FreezeState::active;
	struct stat info{};
	if (::lstat(path.c_str(), &info) < 0)
		return errno == ENOENT ? FreezeState::active : FreezeState::unavailable;
	return safe_file(info) ? FreezeState::frozen : FreezeState::unavailable;
}

bool persist_freeze(const std::string& spool_dir, bool frozen) {
	Descriptor dir(::open(spool_dir.c_str(), O_DIRECTORY | O_CLOEXEC | O_NOFOLLOW | O_RDONLY));
	struct stat info{};
	if (dir.get() < 0 || ::fstat(dir.get(), &info) || info.st_uid != ::geteuid() || (info.st_mode & 0022))
		return false;
	const bool exists = ::fstatat(dir.get(), name, &info, AT_SYMLINK_NOFOLLOW) == 0;
	if (exists ? !safe_file(info) : errno != ENOENT)
		return false;
	if (frozen) {
		const int flags = exists ? O_RDONLY : O_CREAT | O_EXCL | O_WRONLY;
		Descriptor file(::openat(dir.get(), name, flags | O_NOFOLLOW | O_CLOEXEC | O_NONBLOCK, 0600));
		if (file.get() < 0 || ::fstat(file.get(), &info) || !safe_file(info))
			return false;
		if (!exists && ::write(file.get(), "frozen\n", 7) != 7)
			return false;
		if (::fsync(file.get()) != 0)
			return false;
	} else if (exists && ::unlinkat(dir.get(), name, 0) != 0) {
		return false;
	}
	return ::fsync(dir.get()) == 0;
}
}  // namespace etrace::agent
