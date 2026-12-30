#include "agent/policy/host_budget.h"

#include <dirent.h>
#include <fcntl.h>
#include <linux/magic.h>
#include <linux/openat2.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <sys/statfs.h>
#include <sys/syscall.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <chrono>
#include <cstdio>
#include <deque>
#include <filesystem>
#include <format>
#include <sstream>
#include <thread>
#include <vector>

#include "platform/config.h"
#include "platform/digest.h"
#include "platform/hex.h"

namespace etrace::agent::policy {
namespace {
using namespace std::chrono_literals;
constexpr size_t max_holders = 256;

class Handle {
public:
	explicit Handle(int fd) : fd_(fd) {
		if (fd < 0)
			throw Error("cannot open host budget state");
	}
	Handle(const Handle&) = delete;
	Handle& operator=(const Handle&) = delete;
	~Handle() { ::close(fd_); }
	int get() const { return fd_; }

private:
	int fd_;
};

int directory(const std::string& path) {
	open_how options{};
	options.flags = O_CLOEXEC | O_DIRECTORY | O_RDONLY;
	options.resolve = RESOLVE_NO_SYMLINKS;
	return static_cast<int>(::syscall(SYS_openat2, AT_FDCWD, path.c_str(), &options, sizeof(options)));
}

void trusted(int fd, bool directory = false) {
	struct stat info{};
	if (::fstat(fd, &info) || info.st_uid != ::geteuid() ||
	    (directory ? !S_ISDIR(info.st_mode) || (info.st_mode & 07777) != 0700
	               : !S_ISREG(info.st_mode) || info.st_nlink != 1 || (info.st_mode & 07777) != 0600))
		throw Error("unsafe host budget state ownership or mode");
	if (directory) {
		struct statfs fs{};
		if (::fstatfs(fd, &fs) ||
		    (fs.f_type != TMPFS_MAGIC && fs.f_type != EXT4_SUPER_MAGIC && fs.f_type != XFS_SUPER_MAGIC &&
		     fs.f_type != BTRFS_SUPER_MAGIC && fs.f_type != OVERLAYFS_SUPER_MAGIC))
			throw Error("host budget requires a local filesystem");
	}
}

bool lock_exclusive(int fd) {
	if (::flock(fd, LOCK_EX | LOCK_NB) == 0)
		return true;
	if (errno != EWOULDBLOCK && errno != EINTR)
		throw Error("host budget lock unavailable");
	return false;
}

class Locked {
public:
	explicit Locked(int fd) : fd_(fd) {
		auto deadline = std::chrono::steady_clock::now() + 250ms;
		while (!lock_exclusive(fd)) {
			if (std::chrono::steady_clock::now() >= deadline)
				throw Error("host budget lock timeout");
			std::this_thread::sleep_for(2ms);
		}
	}
	Locked(const Locked&) = delete;
	Locked& operator=(const Locked&) = delete;
	~Locked() {
		if (::flock(fd_, LOCK_UN))
			std::fputs("etrace: host budget unlock failed\n", stderr);
	}

private:
	int fd_;
};

std::string prefix() {
	struct stat info{};
	if (::stat("/proc/self/ns/pid", &info))
		throw Error("missing PID namespace identity");
	return std::format("hb-1-{}-{}-", info.st_ino, ::getpid());
}

bool holding(int fd, bool acquire) {
	struct flock lock{};
	lock.l_type = F_WRLCK;
	lock.l_whence = SEEK_SET;
	if (::fcntl(fd, acquire ? F_SETLK : F_GETLK, &lock) < 0)
		throw Error("host budget process lock failed");
	return lock.l_type == F_WRLCK;
}

std::string fields(const HostResources& x) {
	return std::format("{} {} {} {} {} {} {}", x.events_per_second, x.export_bytes_per_second, x.rss_bytes,
	                   x.map_bytes, x.cpu_millis, x.bpf_cpu_millis, x.write_bytes_per_second);
}

std::string policy_digest(const HostBudgetConfig& cfg) {
	return sha256_hex(fields(cfg.capacity) + "/" + fields(cfg.fixed) + "/" + fields(cfg.reserve));
}

std::string record(std::string_view key, std::string_view policy, std::string_view scope,
                   const HostResources& resources) {
	const auto body = std::format("{} {} {} {}", key, policy, scope, fields(resources));
	return body + " " + sha256_hex(body);
}

HostResources read_record(int fd, std::string_view key, std::string_view policy, std::string& scope) {
	std::array<char, 1024> buffer;
	auto n = ::pread(fd, buffer.data(), buffer.size(), 0);
	if (n <= 0 || n == static_cast<ssize_t>(buffer.size()))
		throw Error("host budget lease unreadable");
	std::string text(buffer.data(), n);
	std::istringstream input(text);
	std::string name, digest;
	HostResources resources;
	if (!(input >> name >> digest >> scope >> resources.events_per_second >> resources.export_bytes_per_second >>
	      resources.rss_bytes >> resources.map_bytes >> resources.cpu_millis >> resources.bpf_cpu_millis >>
	      resources.write_bytes_per_second) ||
	    !is_lower_hex(scope, 64) || text != record(key, digest, scope, resources))
		throw Error("host budget lease corrupted");
	if (digest != policy)
		throw Error("host budget capacity, reserve or fixed cost mismatch");
	return resources;
}

void remove_file(int dir, const std::string& file) {
	if (::unlinkat(dir, file.c_str(), 0) && errno != ENOENT)
		throw Error("host budget stale lease cleanup failed");
}

bool matches(int dir, const std::string& name, int fd) {
	struct stat path{}, held{};
	return !::fstatat(dir, name.c_str(), &path, AT_SYMLINK_NOFOLLOW) && !::fstat(fd, &held) &&
	       path.st_ino == held.st_ino && path.st_dev == held.st_dev;
}

struct CloseDirectory {
	void operator()(DIR* stream) const { ::closedir(stream); }
};
}  // namespace

HostResources& HostResources::operator+=(const HostResources& other) {
	SessionResources::operator+=(other);
	write_bytes_per_second += std::min(UINT64_MAX - write_bytes_per_second, other.write_bytes_per_second);
	return *this;
}

HostResources HostResources::peak(const HostResources& other) const {
	return {SessionResources::peak(other), std::max(write_bytes_per_second, other.write_bytes_per_second)};
}

std::string_view HostResources::exceeds(const HostResources& limit) const {
	if (write_bytes_per_second == UINT64_MAX || write_bytes_per_second > limit.write_bytes_per_second)
		return "write_bytes_per_second";
	return SessionResources::exceeds(limit);
}

void decode_fields(config::Fields& f, HostResources& r) {
	decode_fields(f, static_cast<SessionResources&>(r));
	f("write_bytes_per_second", r.write_bytes_per_second);
}

void decode_fields(config::Fields& f, HostBudgetConfig& cfg) {
	f("directory", cfg.directory)("capacity", cfg.capacity)("reserve", cfg.reserve)("fixed", cfg.fixed)("base",
	                                                                                                    cfg.base);
}

void HostBudgetConfig::validate() const {
	const std::filesystem::path path(directory);
	if (!enabled() || !path.is_absolute() || !path.has_filename() ||
	    path.lexically_normal().string() != directory || directory.find('\0') != std::string::npos)
		throw Error("host_budget requires an absolute normalized directory");
	const auto& c = capacity;
	if (!c.events_per_second || !c.export_bytes_per_second || !c.rss_bytes || !c.map_bytes || !c.cpu_millis ||
	    !c.bpf_cpu_millis || !c.write_bytes_per_second || !c.exceeds(c).empty())
		throw Error("host_budget requires seven explicit finite positive limits");
	check({});
}

void HostBudgetConfig::check(HostResources demand) const {
	demand += fixed;
	demand += reserve;
	demand += base;
	if (auto reason = demand.exceeds(capacity); !reason.empty())
		throw Error("host budget exceeded: " + std::string(reason));
}

struct HostBudget::State {
	HostBudgetConfig cfg;
	Handle dir;
	const pid_t creator = ::getpid();
	std::string self = prefix(), key = self + random_hex(16), policy, scope;
	HostResources demand;
	std::unique_ptr<Handle> data, guard;
	using Clock = std::chrono::steady_clock;
	std::deque<std::pair<Clock::time_point, double>> rolling;

	State(const HostBudgetConfig& config, std::string_view owner, HostResources requested)
	    : cfg(config),
	      dir(directory(cfg.directory)),
	      policy(policy_digest(cfg)),
	      scope(sha256_hex(owner)),
	      demand(requested) {
		trusted(dir.get(), true);
		demand += cfg.base;
	}

	~State() {
		if (creator != ::getpid() || !data)
			return;
		try {
			Handle current(directory(cfg.directory));
			Locked lock(current.get());
			if (!matches(current.get(), ".", dir.get()))
				throw Error("host budget directory replaced");
			if (guard && matches(dir.get(), key + ".pid", guard->get()))
				remove_file(dir.get(), key + ".pid");
			if (matches(dir.get(), key + ".lease", data->get()))
				remove_file(dir.get(), key + ".lease");
		} catch (const std::exception&) {
			std::fputs("etrace: host budget cleanup deferred until next scan\n", stderr);
		}
	}

	void create() {
		auto make = [&](const std::string& name) {
			const int flags = O_NOFOLLOW | O_RDWR | O_CREAT | O_EXCL | O_CLOEXEC;
			return std::make_unique<Handle>(::openat(dir.get(), name.c_str(), flags, 0600));
		};
		data = make(key + ".lease");
		if (!lock_exclusive(data->get()))
			throw Error("host budget lease busy");
		guard = make(key + ".pid");
		if (!holding(guard->get(), true))
			throw Error("host budget guard busy");
		trusted(data->get());
		trusted(guard->get());
	}

	void update(const HostResources& used) {
		const auto text = record(key, policy, scope, used);
		if (::pwrite(data->get(), text.data(), text.size(), 0) != static_cast<ssize_t>(text.size()) ||
		    ::ftruncate(data->get(), text.size()))
			throw Error("cannot publish host budget usage");
	}

	std::vector<std::string> entries() const {
		const auto copy = ::openat(dir.get(), ".", O_DIRECTORY | O_RDONLY | O_CLOEXEC);
		if (copy < 0)
			throw Error("cannot open host budget directory");
		std::unique_ptr<DIR, CloseDirectory> stream(::fdopendir(copy));
		if (!stream) {
			::close(copy);
			throw Error("cannot scan host budget directory");
		}
		std::vector<std::string> names;
		for (size_t n = 0;; ++n) {
			errno = 0;
			const auto* entry = ::readdir(stream.get());
			if (!entry) {
				if (errno)
					throw Error("incomplete host budget scan");
				return names;
			}
			if (n >= 4 * max_holders + 16)
				throw Error("host budget directory full");
			std::string_view name(entry->d_name);
			if (!name.starts_with("hb-"))
				continue;
			if (!name.starts_with("hb-1-") || (!name.ends_with(".lease") && !name.ends_with(".pid")))
				throw Error("unknown host budget format");
			if (name.ends_with(".lease"))
				names.emplace_back(name.substr(0, name.size() - 6));
		}
	}

	bool live(const std::string& name, int fd) const {
		if (lock_exclusive(fd))
			return false;
		// POSIX locks vanish at process exit even when a fork child inherited the data descriptor.
		// Opening and closing our own guard would release its process lock.
		if (name.starts_with(self))
			return true;
		Handle owner(
		        ::openat(dir.get(), (name + ".pid").c_str(), O_NOFOLLOW | O_NONBLOCK | O_RDONLY | O_CLOEXEC));
		trusted(owner.get());
		return holding(owner.get(), false);
	}

	void windows(HostUsage& sample) {
		auto dimension = [&](std::string_view name, auto field) {
			const auto ratio = static_cast<double>(sample.committed.*field) / (cfg.capacity.*field);
			if (ratio > sample.utilization) {
				sample.utilization = ratio;
				sample.bottleneck = name;
			}
		};
		dimension("cpu_millis", &HostResources::cpu_millis);
		dimension("bpf_cpu_millis", &HostResources::bpf_cpu_millis);
		dimension("rss_bytes", &HostResources::rss_bytes);
		dimension("map_bytes", &HostResources::map_bytes);
		dimension("events_per_second", &HostResources::events_per_second);
		dimension("write_bytes_per_second", &HostResources::write_bytes_per_second);
		dimension("export_bytes_per_second", &HostResources::export_bytes_per_second);
		const auto now = Clock::now();
		while (!rolling.empty() && now - rolling.front().first >= 60s)
			rolling.pop_front();
		if (rolling.empty() || now - rolling.back().first >= 1s)
			rolling.emplace_back(now, sample.utilization);
		else
			rolling.back().second = sample.utilization;
		uint32_t recent = 0;
		for (const auto& [at, value] : rolling) {
			sample.mean_60s += value;
			if (now - at < 10s) {
				sample.mean_10s += value;
				++recent;
			}
		}
		sample.samples = rolling.size();
		sample.mean_10s /= recent;
		sample.mean_60s /= sample.samples;
	}

	HostUsage sample(HostResources measured, bool admit) {
		if (creator != ::getpid())
			throw Error("host budget lease inherited across fork");
		Handle current(directory(cfg.directory));
		trusted(current.get(), true);
		Locked lock(current.get());
		if (!matches(current.get(), ".", dir.get()))
			throw Error("host budget directory replaced");
		HostUsage result{cfg.reserve};
		result.committed += cfg.fixed;
		bool own = false;
		for (const auto& name : entries()) {
			Handle fd(::openat(dir.get(), (name + ".lease").c_str(),
			                   O_NOFOLLOW | O_NONBLOCK | O_RDONLY | O_CLOEXEC));
			trusted(fd.get());
			if (!live(name, fd.get())) {
				remove_file(dir.get(), name + ".pid");
				remove_file(dir.get(), name + ".lease");
				continue;
			}
			std::string holder;
			const auto usage = read_record(fd.get(), name, policy, holder);
			if (name == key) {
				if (admit || holder != scope || !matches(dir.get(), key + ".lease", data->get()) ||
				    !matches(dir.get(), key + ".pid", guard->get()))
					throw Error("host budget lease identity changed");
				own = true;
				continue;
			}
			if (holder == scope)
				throw Error("host budget owner conflict");
			result.committed += usage;
			++result.holders;
		}
		if (!admit && !own)
			throw Error("host budget lease lost");
		if (++result.holders > max_holders)
			throw Error("host budget holder count exceeded");
		const auto usage = demand.peak(measured);
		result.committed += usage;
		const auto reason = result.committed.exceeds(cfg.capacity);
		result.limited = !reason.empty();
		result.memory_exceeded = result.committed.rss_bytes > cfg.capacity.rss_bytes ||
		                         result.committed.map_bytes > cfg.capacity.map_bytes;
		if (admit) {
			if (result.limited)
				throw Error("host budget exceeded: " + std::string(reason));
			create();
		}
		update(usage);
		return result;
	}
};

HostBudget::HostBudget(const HostBudgetConfig& cfg, std::string_view scope, HostResources demand) {
	if (scope.empty() || scope.size() > 4096)
		throw Error("invalid host budget ownership");
	cfg.validate();
	cfg.check(demand);
	state_ = std::make_unique<State>(cfg, scope, demand);
	state_->sample({}, true);
}

HostBudget::~HostBudget() = default;

HostUsage HostBudget::observe(HostResources measured) {
	auto sample = state_->sample(measured, false);
	state_->windows(sample);
	return sample;
}

}  // namespace etrace::agent::policy
