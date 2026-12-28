#include "graph_worker/shadow.h"

#include <dirent.h>
#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
#include <memory>
#include <utility>

#include "causality/v1/shadow.pb.h"
#include "platform/digest.h"
#include "platform/error.h"

namespace etrace::causality {
namespace {
constexpr size_t max_input = 32U << 20;
constexpr size_t capacity = 512U << 20;

struct File {
	explicit File(int handle) : fd(handle) {}
	File(const File&) = delete;
	File& operator=(const File&) = delete;
	~File() {
		if (fd >= 0)
			::close(fd);
	}
	int fd;
};

int directory(const std::string& path) {
	struct stat info{};
	File handle(open(path.c_str(), O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC));
	if (path.empty() || path.front() != '/' || handle.fd < 0 || fstat(handle.fd, &info) ||
	    info.st_uid != geteuid() || (info.st_mode & 0777) != 0700)
		throw Error("shadow inbox requires a private directory");
	return std::exchange(handle.fd, -1);
}

bool publish(const std::string& path, const std::string& data, bool impact) {
	File dir(directory(path));
	if (flock(dir.fd, LOCK_EX | LOCK_NB))
		return false;
	const auto name = sha256_hex(data) + (impact ? ".impact.pb" : ".pb");
	constexpr auto pending = ".etrace.pending";
	if (unlinkat(dir.fd, pending, 0) && errno != ENOENT)
		return false;
	auto close_dir = [](DIR* d) { closedir(d); };
	File scan(openat(dir.fd, ".", O_RDONLY | O_DIRECTORY | O_CLOEXEC));
	std::unique_ptr<DIR, decltype(close_dir)> entries(fdopendir(scan.fd), close_dir);
	if (!entries)
		return false;
	scan.fd = -1;
	size_t files = 0, bytes = data.size();
	while (true) {
		errno = 0;
		const auto* next = readdir(entries.get());
		if (!next) {
			if (errno)
				return false;
			break;
		}
		const std::string_view item = next->d_name;
		if (item == "." || item == ".." || item == name)
			continue;
		struct stat info{};
		if (fstatat(dir.fd, next->d_name, &info, AT_SYMLINK_NOFOLLOW)) {
			if (errno == ENOENT)
				continue;
			return false;
		}
		if (++files >= 128 || !S_ISREG(info.st_mode) || info.st_size < 0 ||
		    static_cast<uint64_t>(info.st_size) > capacity - bytes)
			return false;
		bytes += info.st_size;
	}
	File out(openat(dir.fd, pending, O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC, 0600));
	if (out.fd < 0)
		return false;
	size_t offset = 0;
	while (offset < data.size()) {
		const auto written = write(out.fd, data.data() + offset, data.size() - offset);
		if (written < 0 && errno == EINTR)
			continue;
		if (written <= 0)
			return false;
		offset += written;
	}
	return fsync(out.fd) == 0 && renameat(dir.fd, pending, dir.fd, name.c_str()) == 0 && fsync(dir.fd) == 0;
}
}  // namespace

ShadowInbox::ShadowInbox(std::string path, telemetry::Registry& registry)
    : directory_(std::move(path)),
      dropped_(registry.counter("etrace_shadow_dropped_total")),
      written_(registry.counter("etrace_shadow_written_total")) {
	File checked(directory(directory_));
	writer_ = std::jthread([this](std::stop_token stop) { drain(stop); });
}

void ShadowInbox::offer(const v1::WindowInput& input, const v1::ImpactFilter* filter) noexcept {
	try {
		if (input.has_manifest() && input.revision() && input.ByteSizeLong() <= max_input) {
			std::string data;
			if (filter) {
				v1::ImpactReplay replay;
				*replay.mutable_window() = input;
				*replay.mutable_filter() = *filter;
				if (replay.ByteSizeLong() <= max_input)
					data = replay.SerializeAsString();
			} else
				data = input.SerializeAsString();
			std::lock_guard guard(mutex_);
			if (pending_.empty() && !data.empty()) {
				pending_ = std::move(data);
				impact_ = filter != nullptr;
				ready_.notify_one();
				return;
			}
		}
	} catch (...) {
		dropped_.Increment();
		return;
	}
	dropped_.Increment();
}

void ShadowInbox::drain(std::stop_token stop) noexcept {
	for (;;) {
		try {
			std::string data;
			bool impact;
			{
				std::unique_lock guard(mutex_);
				if (!ready_.wait(guard, stop, [&] { return !pending_.empty(); }))
					return;
				data.swap(pending_);
				impact = impact_;
			}
			if (publish(directory_, data, impact))
				written_.Increment();
			else
				dropped_.Increment();
		} catch (...) {
			dropped_.Increment();
			if (stop.stop_requested())
				return;
		}
	}
}
}  // namespace etrace::causality
