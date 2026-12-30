#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

#include <array>
#include <cstdio>
#include <filesystem>
#include <iostream>

#include "etrace/v1/ingest.pb.h"
#include "platform/hex.h"
#include "recorder/history.h"

namespace {
using namespace etrace;
namespace fs = std::filesystem;
namespace pb = recorder::pb;
using namespace std::chrono_literals;

enum class Boundary { none, wal_prepare, wal_published, data_synced, committed, pin, renamed, disk_full, read_only };
Boundary boundary;
int data_syncs;

void crash(Boundary point) {
	if (boundary == point) {
		::kill(::getpid(), SIGKILL);
		::_exit(70);
	}
}

void require(bool ok, const char* reason) {
	if (!ok)
		throw Error(reason);
}
struct Scope {
	fs::path dir = fs::temp_directory_path() / ("etrace-recovery-" + random_hex(12));
	~Scope() {
		std::error_code ec;
		fs::remove_all(dir, ec);
		if (ec)
			std::cerr << "test cleanup failed: " << ec.message() << '\n';
	}
};

void run(Boundary point) {
	Scope scope;
	recorder::HistoryOptions opts;
	opts.state_dir = scope.dir;
	opts.free_space_floor = 0;
	pb::CaptureMetadata meta;
	meta.set_tenant("lab");
	meta.set_run_id("r");
	meta.set_host_id("a");
	meta.set_boot_id("boot");
	meta.set_session_id("session");
	meta.set_job_id("job");
	meta.set_process_generation("target");
	v1::Batch b;
	b.set_id("b1");
	const auto bytes = b.SerializeAsString();
	const auto pid = ::fork();
	require(pid >= 0, "cannot fork");
	if (!pid) {
		::alarm(10);
		recorder::History history(opts, meta);
		boundary = point;
		try {
			history.append(pb::BATCH, bytes, b.id());
			history.pin("fault", "request", 1min, 0ms);
			history.publish("fault");
		} catch (const Error& e) {
			if (point == Boundary::disk_full || point == Boundary::read_only)
				::_exit(history.stats().dropped == 1 ? 0 : 72);
			std::cerr << e.what() << '\n';
			::_exit(73);
		}
		::_exit(74);
	}
	int status = 0;
	require(::waitpid(pid, &status, 0) == pid, "waitpid failed");
	auto rejected = point == Boundary::disk_full || point == Boundary::read_only;
	if (rejected)
		require(WIFEXITED(status) && WEXITSTATUS(status) == 0, "write failure was not reported");
	else
		require(WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL, "crash boundary not reached");
	std::string digest;
	{
		recorder::History history(opts, meta);
		const auto durable = !rejected && point != Boundary::wal_prepare;
		require(history.stats().archived == static_cast<unsigned>(durable), "wrong durable prefix");
		if (point == Boundary::pin)
			require(history.stats().pins == 1, "lost persistent pin");
		if (point == Boundary::renamed)
			require(history.stats().pins == 0, "published pin not reconciled");
		history.append(pb::BATCH, bytes, b.id());
		history.pin("fault", "request", 1min, 0ms);
		recorder::ArchiveReader reader(history.publish("fault"));
		digest = reader.id();
		int batches = 0;
		for (const auto& entry : reader.index().frames()) {
			if (entry.kind() == pb::BATCH) {
				require(reader.read(entry.ordinal()) == bytes, "wrong recovered bytes");
				++batches;
			}
		}
		require(batches == 1, "missing or duplicate profile record");
	}
	recorder::History reopened(opts, meta);
	require(recorder::ArchiveReader(reopened.publish("fault")).id() == digest, "changed published digest");
}
}  // namespace

extern "C" int __real_fsync(int);
extern "C" int __real_renameat(int, const char*, int, const char*);
extern "C" int __real_renameat2(int, const char*, int, const char*, unsigned);

extern "C" int __wrap_fsync(int fd) {
	char proc[64];
	std::snprintf(proc, sizeof(proc), "/proc/self/fd/%d", fd);
	std::array<char, 4096> bytes{};
	auto n = ::readlink(proc, bytes.data(), bytes.size());
	std::string_view path(bytes.data(), n > 0 ? n : 0);
	if (path.ends_with("/pending.tmp") && (boundary == Boundary::disk_full || boundary == Boundary::read_only)) {
		errno = boundary == Boundary::disk_full ? ENOSPC : EROFS;
		return -1;
	}
	const int result = __real_fsync(fd);
	if (result == 0) {
		if (path.ends_with("/pending.tmp"))
			crash(Boundary::wal_prepare);
		if (boundary != Boundary::none && path.ends_with(".active"))
			crash(++data_syncs == 1 ? Boundary::data_synced : Boundary::committed);
	}
	return result;
}
extern "C" int __wrap_renameat(int from, const char* old, int to, const char* name) {
	const int result = __real_renameat(from, old, to, name);
	if (result == 0) {
		if (std::string_view(name) == "pending")
			crash(Boundary::wal_published);
		if (std::string_view(name).ends_with(".pin"))
			crash(Boundary::pin);
	}
	return result;
}
extern "C" int __wrap_renameat2(int from, const char* old, int to, const char* name, unsigned flags) {
	const int result = __real_renameat2(from, old, to, name, flags);
	if (result == 0 && std::string_view(name).ends_with(".etrace"))
		crash(Boundary::renamed);
	return result;
}
int main() try {
	for (auto point : {Boundary::wal_prepare, Boundary::wal_published, Boundary::data_synced, Boundary::committed,
	                   Boundary::pin, Boundary::renamed, Boundary::disk_full, Boundary::read_only}) {
		std::cerr << "boundary=" << static_cast<int>(point) << "\n";
		run(point);
	}
	std::cout << "6 crash boundaries and 2 failed syncs recovered\n";
	return 0;
} catch (const std::exception& e) {
	std::cerr << e.what() << '\n';
	return 1;
}
