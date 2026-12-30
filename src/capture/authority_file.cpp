#include "capture/authority_file.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include "platform/error.h"
#include "recorder/io.h"

namespace etrace::capture {
namespace {

struct stat check(int fd, bool directory) {
	struct stat st{};
	if (::fstat(fd, &st) || (st.st_uid != 0 && st.st_uid != ::geteuid()) || (st.st_mode & 0022) ||
	    (directory ? !S_ISDIR(st.st_mode) : !S_ISREG(st.st_mode) || st.st_nlink != 1))
		throw Error("unsafe local configuration or grant owner, permissions or file type");
	return st;
}

}  // namespace

std::string read_authority_file(const std::filesystem::path& path, size_t limit) {
	auto dir = recorder::io::parent(path);
	check(dir.get(), true);
	recorder::io::File file(::openat(dir.get(), path.filename().c_str(),
	                                 O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK | O_NOCTTY));
	const auto before = check(file.get(), false);
	if (before.st_size <= 0 || static_cast<uint64_t>(before.st_size) > limit)
		throw Error("local configuration or grant is empty or exceeds the size limit");
	auto raw = file.read(0, static_cast<uint64_t>(before.st_size));
	const auto after = check(file.get(), false);
	struct stat named{};
	if (before.st_size != after.st_size || before.st_ctim.tv_sec != after.st_ctim.tv_sec ||
	    before.st_ctim.tv_nsec != after.st_ctim.tv_nsec ||
	    ::fstatat(dir.get(), path.filename().c_str(), &named, AT_SYMLINK_NOFOLLOW) ||
	    named.st_ino != after.st_ino || named.st_dev != after.st_dev)
		throw Error("local configuration or grant changed while being read");
	return raw;
}

}  // namespace etrace::capture
