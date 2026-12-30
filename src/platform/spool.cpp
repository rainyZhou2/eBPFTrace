#include "platform/spool.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#include <algorithm>
#include <cerrno>
#include <cstring>
#include <filesystem>
#include <format>
#include <limits>

#include "platform/digest.h"
#include "platform/error.h"
#include "platform/time.h"

namespace fs = std::filesystem;
namespace etrace::spool {
namespace {

[[noreturn]] void fail(std::string_view op, const std::string& path) {
	const auto err = errno;
	throw Error(std::format("spool: {} {}: {}", op, path, std::strerror(err)));
}

struct File {
	int fd;
	explicit File(const std::string& p, int flags) : fd(::open(p.c_str(), flags | O_NOFOLLOW | O_CLOEXEC, 0600)) {
		if (fd < 0)
			fail("open", p);
	}
	File(const File&) = delete;
	File& operator=(const File&) = delete;
	~File() {
		if (fd >= 0)
			::close(fd);
	}
	void sync(const std::string& p) {
		if (::fsync(fd))
			fail("sync", p);
		int f = fd;
		fd = -1;
		if (::close(f))
			fail("close", p);
	}
};
struct Permit {
	std::binary_semaphore& io;
	explicit Permit(std::binary_semaphore& v) : io(v) {
		if (!io.try_acquire_for(10s))
			throw Error("spool I/O busy");
	}
	Permit(const Permit&) = delete;
	Permit& operator=(const Permit&) = delete;
	~Permit() { io.release(); }
};
void sync_dir(const std::string& dir) {
	File(dir, O_DIRECTORY | O_RDONLY).sync(dir);
}
void write_sync(const std::string& path, std::string_view data) {
	File f(path, O_CREAT | O_EXCL | O_WRONLY);
	try {
		while (!data.empty()) {
			auto n = ::write(f.fd, data.data(), data.size());
			if (n < 0 && errno == EINTR)
				continue;
			if (n <= 0)
				fail("write", path);
			data.remove_prefix(static_cast<size_t>(n));
		}
		f.sync(path);
	} catch (...) {
		if (::unlink(path.c_str()) != 0)
			fail("cleanup", path);
		throw;
	}
}
constexpr int64_t max_record = 256LL << 20;
}  // namespace

Spool::Spool(std::string dir, int64_t max_bytes) : dir_(std::move(dir)), max_bytes_(max_bytes) {
	fs::create_directories(dir_);
	if (!fs::is_directory(fs::symlink_status(dir_)))
		throw Error("invalid spool directory");
	fs::permissions(dir_, fs::perms::owner_all, fs::perm_options::replace);
	for (auto& de : fs::directory_iterator(dir_)) {
		auto name = de.path().filename().string();
		if (!name.ends_with(".rec") && !name.ends_with(".rec.bad") && !name.ends_with(".rec.tmp"))
			continue;
		if (!fs::is_regular_file(de.symlink_status()))
			throw Error("spool: non-regular entry");
		if (name.ends_with(".tmp")) {
			fs::remove(de.path());
			continue;
		}
		auto sz = de.file_size();
		if (sz > static_cast<uint64_t>(INT64_MAX - bad_bytes_ - size_.load()))
			throw Error("spool size overflow");
		Entry e{name, static_cast<int64_t>(sz)};
		if (name.ends_with(".bad")) {
			bad_bytes_ += e.size;
			bad_.push_back(std::move(e));
		} else {
			size_ += e.size;
			entries_.push_back(std::move(e));
		}
	}
	entries_.sort([](const Entry& a, const Entry& b) { return a.name < b.name; });
	recent_ = entries_.end();
	std::ranges::sort(bad_, {}, &Entry::name);
	count_ = entries_.size();
	trim_bad();
	trim(nullptr);
	sync_dir(dir_);
}

void Spool::put(std::string_view data, std::vector<Record>* losses) {
	if (data.empty() || data.size() > max_record ||
	    (max_bytes_ > 0 && data.size() > static_cast<uint64_t>(max_bytes_)))
		throw Error("spool record outside byte budget");
	auto hash = sha256_hex(data);
	Permit permit(io_);
	// A backwards wall step must not change FIFO order after restart.
	uint64_t stamp = static_cast<uint64_t>(unix_nano(now()));
	if (!entries_.empty() && entries_.back().name.size() >= 27 && entries_.back().name[20] == '-') {
		const auto token = entries_.back().name.substr(0, 20);
		if (token.find_first_not_of("0123456789") == std::string::npos) {
			auto prev = std::stoull(token);
			if (prev >= INT64_MAX)
				throw Error("invalid spool timestamp");
			if (prev >= stamp)
				stamp = prev + 1;
		}
	}
	auto name = std::format("{:020}-000000-sha256-{}.rec", stamp, hash);
	auto path = (fs::path(dir_) / name).string();
	auto tmp = path + ".tmp";
	write_sync(tmp, data);
	if (::rename(tmp.c_str(), path.c_str()) != 0) {
		auto err = errno;
		if (::unlink(tmp.c_str()) != 0)
			fail("cleanup", tmp);
		errno = err;
		fail("rename", path);
	}
	entries_.push_back({name, static_cast<int64_t>(data.size()), Clock::now()});
	if (recent_ == entries_.end())
		recent_ = std::prev(entries_.end());
	size_ += static_cast<int64_t>(data.size());
	count_ = entries_.size();
	sync_dir(dir_);
	trim(losses);
}

std::optional<Record> Spool::read(const Entry& e) {
	if (e.size <= 0 || e.size > max_record)
		return {};
	const auto path = (fs::path(dir_) / e.name).string();
	File f(path, O_RDONLY | O_NONBLOCK);
	struct stat st{};
	if (::fstat(f.fd, &st))
		fail("stat", path);
	if (!S_ISREG(st.st_mode) || st.st_size != e.size)
		return {};
	std::string data(static_cast<size_t>(e.size), '\0');
	size_t off = 0;
	while (off < data.size()) {
		auto n = ::read(f.fd, data.data() + off, data.size() - off);
		if (n < 0 && errno == EINTR)
			continue;
		if (n < 0)
			fail("read", path);
		if (n == 0)
			return {};
		off += static_cast<size_t>(n);
	}
	if (auto pos = e.name.find("-sha256-");
	    pos != std::string::npos && e.name.substr(pos + 8) != sha256_hex(data) + ".rec")
		return {};
	return Record{e.name, std::move(data)};
}

std::optional<Record> Spool::peek(Lane lane, Clock::time_point cutoff) {
	Permit permit(io_);
	if (lane != Lane::fifo)
		while (recent_ != entries_.end() && recent_->queued <= cutoff)
			++recent_;
	while (!entries_.empty()) {
		auto it = lane == Lane::recent ? recent_ : entries_.begin();
		if (it == entries_.end() || (lane == Lane::backlog && it == recent_))
			return {};
		if (auto r = read(*it))
			return r;
		remove(it, true);
	}
	return {};
}

void Spool::ack(const std::string& id) {
	erase(id, false);
}
void Spool::quarantine(const std::string& id) {
	erase(id, true);
}
void Spool::erase(const std::string& id, bool damaged) {
	Permit permit(io_);
	auto it = recent_ != entries_.end() && recent_->name == id ? recent_
	                                                           : std::ranges::find(entries_, id, &Entry::name);
	if (it != entries_.end())
		remove(it, damaged);
}

void Spool::trim(std::vector<Record>* losses) {
	size_t captured = 0;
	while ((max_bytes_ > 0 && size_ > max_bytes_) || entries_.size() > 262144) {
		if (losses && captured + entries_.front().size <= static_cast<size_t>(16 << 20) &&
		    losses->size() < 256) {
			auto r = read(entries_.front());
			if (!r) {
				remove(entries_.begin(), true);
				continue;
			}
			captured += r->data.size();
			losses->push_back(std::move(*r));
		}
		remove(entries_.begin(), false);
		++evicted_;
	}
}
void Spool::trim_bad() {
	while (!bad_.empty() &&
	       (bad_.size() > 16 ||
	        bad_bytes_ > std::min<int64_t>(max_bytes_ > 0 ? max_bytes_ : 64LL << 20, 64LL << 20))) {
		auto path = (fs::path(dir_) / bad_.front().name).string();
		if (::unlink(path.c_str()))
			fail("prune", path);
		bad_bytes_ -= bad_.front().size;
		bad_.pop_front();
	}
}
void Spool::remove(Entries::iterator it, bool damaged) {
	const auto& e = *it;
	auto path = (fs::path(dir_) / e.name).string();
	if (damaged) {
		if (::rename(path.c_str(), (path + ".bad").c_str()))
			fail("quarantine", path);
		++corrupted_;
		bad_.push_back({e.name + ".bad", e.size});
		bad_bytes_ += e.size;
	} else if (::unlink(path.c_str()))
		fail("unlink", path);
	size_ -= e.size;
	if (it == recent_)
		++recent_;
	entries_.erase(it);
	count_ = entries_.size();
	if (damaged)
		trim_bad();
	sync_dir(dir_);
}
}  // namespace etrace::spool
