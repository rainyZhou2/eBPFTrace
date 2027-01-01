// SPDX-License-Identifier: Apache-2.0
#include "storage_capture.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#include <zlib.h>

#include <array>
#include <atomic>
#include <cerrno>
#include <mutex>
#include <stdexcept>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

namespace etrace::storage {
namespace {
constexpr size_t max_records = 65536;
constexpr size_t max_bytes = 32u << 20;
constexpr size_t max_line = 16384;

struct Descriptor {
	explicit Descriptor(int value) : fd(value) {
		if (fd < 0)
			throw std::system_error(errno, std::generic_category(), "open journal");
	}
	Descriptor(const Descriptor&) = delete;
	Descriptor& operator=(const Descriptor&) = delete;
	~Descriptor() { ::close(fd); }
	int fd;
};

void check(bool valid) {
	if (!valid)
		throw std::invalid_argument("invalid storage record");
}

std::string token(std::string_view value) {
	constexpr std::string_view allowed = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._:+-";
	check(!value.empty() && value.size() <= 128 && value.find_first_not_of(allowed) == std::string_view::npos);
	return std::string(value);
}

std::string optional_token(std::string_view value) {
	return value.empty() ? "" : token(value);
}

const char* status(Outcome value) {
	constexpr std::array names{"SATISFIED", "ERROR", "TIMED_OUT", "CANCELLED"};
	return names.at(static_cast<size_t>(value));
}

std::string object_fields(const ObjectKey& object) {
	return token(object.endpoint_scope) + "\t" + token(object.bucket_token) + "\t" + token(object.object_token) +
	       "\t" + token(object.version_id) + "\t" + optional_token(object.upload_id) + "\t" +
	       std::to_string(object.part_no);
}

std::string request_fields(const Request& r) {
	check(r.operation == Operation::Read || r.operation == Operation::Write);
	return token(r.request_id) + "\t" + std::to_string(r.attempt) +
	       (r.operation == Operation::Read ? "\tREAD\t" : "\tWRITE\t") + std::to_string(r.offset) + "\t" +
	       std::to_string(r.length) + "\t" + std::to_string(r.issue_ns);
}

std::string names(std::span<const std::string_view> values) {
	check(values.size() <= 64);
	std::string out;
	for (auto value : values)
		out += "\t" + token(value);
	return out;
}

std::string commit_fields(const Commit& c) {
	constexpr std::array modes{"ALL", "ANY", "QUORUM"};
	check(c.required > 0 && c.required == c.accepted.size());
	return token(c.request_id) + "\t" + std::to_string(c.attempt) + "\t" + std::to_string(c.at_ns) + "\t" +
	       status(c.status) + "\t" + modes.at(static_cast<size_t>(c.predicate)) + "\t" +
	       std::to_string(c.required) + "\t" + std::to_string(c.decode_start_ns) + "\t" +
	       std::to_string(c.decode_ns) + names(c.accepted);
}

bool write_record(int fd, std::string_view bytes) {
	while (!bytes.empty()) {
		const auto n = ::write(fd, bytes.data(), bytes.size());
		if (n < 0 && errno == EINTR)
			continue;
		if (n <= 0)
			return false;
		bytes.remove_prefix(static_cast<size_t>(n));
	}
	return true;
}

int open_private(int directory, const std::string& name, size_t limit) {
	struct stat info{};
	check(limit > 0 && limit <= 16384 && name != "." && name != ".." && !name.ends_with(".pending"));
	check(fstat(directory, &info) == 0 && info.st_uid == geteuid() && !(info.st_mode & 0077));
	return openat(directory, (name + ".pending").c_str(), O_CREAT | O_WRONLY | O_EXCL | O_NOFOLLOW | O_CLOEXEC,
	              0600);
}
}  // namespace

struct Journal::Impl {
	struct Join {
		std::string_view future;
		uint64_t generation, end_ns;
	};
	const std::thread::id owner = std::this_thread::get_id();
	const pid_t pid = getpid();
	Role role;
	size_t capacity;
	std::string name, staging;
	const std::string boot;
	std::string joined_future;
	uint64_t joined_generation = 0, joined_end_ns = 0;
	Descriptor directory, file;
	std::atomic<uint64_t> lost{0};
	std::mutex mutex;
	std::vector<std::string> queue;
	size_t count = 0, bytes = 0;
	uLong crc = 0;
	bool closed = false;

	Impl(const std::string& path, const std::string& filename, const Scope& scope, size_t limit)
	    : role(scope.role),
	      capacity(limit),
	      name(token(filename)),
	      staging(name + ".pending"),
	      boot(scope.boot),
	      directory(open(path.c_str(), O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC)),
	      file(open_private(directory.fd, name, limit)) {
		constexpr std::array roles{"client", "server", "trainer"};
		const auto header = "ETRACE_STORAGE_1\t" + token(scope.job) + "\t" + token(scope.cluster) + "\t" +
		                    token(scope.capture_id) + "\t" + token(scope.snapshot) + "\t" + token(scope.host) +
		                    "\t" + token(scope.boot) + "\t" + roles.at(static_cast<size_t>(role)) + "\n";
		check(write_record(file.fd, header));
		crc = crc32(0, reinterpret_cast<const Bytef*>(header.data()), static_cast<uInt>(header.size()));
		bytes = header.size();
	}

	template <typename Format>
	bool enqueue(Role expected, Format format, const Join* joined = nullptr) noexcept {
		try {
			if (pid == getpid() && role == expected) {
				auto row = format();
				row += '\n';
				std::lock_guard lock(mutex);
				if (!closed && queue.size() < capacity && count < max_records &&
				    row.size() <= max_line && bytes + row.size() + 64 <= max_bytes) {
					queue.push_back(std::move(row));
					if (joined) {
						joined_future = joined->future;
						joined_generation = joined->generation;
						joined_end_ns = joined->end_ns;
					}
					bytes += queue.back().size();
					++count;
					return true;
				}
			}
		} catch (...) {
			// Telemetry errors must not escape into storage completion handlers.
		}
		++lost;
		return false;
	}

	bool drain(bool last) {
		if (owner != std::this_thread::get_id() || pid != getpid())
			return false;
		std::vector<std::string> batch;
		{
			std::lock_guard lock(mutex);
			if (closed)
				return false;
			closed = last;
			queue.swap(batch);
		}
		for (const auto& row : batch) {
			if (!write_record(file.fd, row)) {
				++lost;
				return false;
			}
			crc = crc32(crc, reinterpret_cast<const Bytef*>(row.data()), static_cast<uInt>(row.size()));
		}
		if (fsync(file.fd) != 0) {
			++lost;
			return false;
		}
		if (!last)
			return lost == 0;
		if (lost || count == 0)
			return false;
		auto footer = "SEAL\t" + std::to_string(count) + "\t" + std::to_string(crc) + "\n";
		return write_record(file.fd, footer) && fsync(file.fd) == 0 &&
		       linkat(directory.fd, staging.c_str(), directory.fd, name.c_str(), 0) == 0 &&
		       unlinkat(directory.fd, staging.c_str(), 0) == 0 && fsync(directory.fd) == 0;
	}
};

Journal::Journal(const std::string& path, const std::string& name, const Scope& scope, size_t capacity)
    : impl_(std::make_unique<Impl>(path, name, scope, capacity)) {}
Journal::~Journal() = default;

bool Journal::request(const Request& r, const ThreeFSKey& k) noexcept {
	return impl_->enqueue(Role::Client, [&] {
		return "3FS\t" + request_fields(r) + "\t" + token(k.file_id) + "\t" +
		       std::to_string(k.file_generation) + "\t" + token(k.chunk_id) + "\t" + token(k.table_id) + "\t" +
		       token(k.table_version) + "\t" + token(k.chain_id) + "\t" + token(k.chain_version);
	});
}

bool Journal::request(const Request& r, const ObjectKey& k) noexcept {
	return impl_->enqueue(Role::Client, [&] { return "OBJECT\t" + request_fields(r) + "\t" + object_fields(k); });
}

bool Journal::issue(const PhysicalIO& io, const ObjectKey* observed) noexcept {
	return impl_->enqueue(Role::Server, [&] {
		return "ISSUE\t" + token(io.request_id) + "\t" + std::to_string(io.attempt) + "\t" + token(io.io_id) +
		       "\t" + token(io.target) + "\t" + token(io.device) + "\t" + std::to_string(io.target_generation) +
		       "\t" + std::to_string(io.device_generation) + "\t" + token(io.role) + "\t" + token(io.fragment) +
		       "\t" + std::to_string(io.offset) + "\t" + std::to_string(io.length) + "\t" +
		       std::to_string(io.issue_ns) + "\t" + std::to_string(io.buffered) + "\t" +
		       optional_token(io.retry_of) + "\t" + std::to_string(io.backoff_ns) + "\t" +
		       optional_token(io.physical_id) + (observed ? "\t" + object_fields(*observed) : "");
	});
}

bool Journal::reject() noexcept {
	++impl_->lost;
	return false;
}

bool Journal::bind_threefs(std::string_view io, std::string_view cluster, std::string_view node, std::string_view chunk,
                           std::string_view chain, std::string_view version, Operation op, uint64_t offset,
                           uint64_t length) noexcept {
	return impl_->enqueue(Role::Server, [&] {
		return "3FS_BIND\t" + token(io) + "\t" + token(cluster) + "\t" + token(node) + "\t" + token(chunk) +
		       "\t" + token(chain) + "\t" + token(version) +
		       (op == Operation::Write ? "\tWRITE\t" : "\tREAD\t") + std::to_string(offset) + "\t" +
		       std::to_string(length);
	});
}

bool Journal::merge(std::string_view io, std::span<const RequestRef> requests) noexcept {
	return impl_->enqueue(Role::Server, [&] {
		check(requests.size() >= 2 && requests.size() <= 64);
		auto fields = "MERGE\t" + token(io);
		for (const auto& request : requests)
			fields += "\t" + token(request.request_id) + "\t" + std::to_string(request.attempt);
		return fields;
	});
}

bool Journal::dispatch(std::string_view io, uint64_t at) noexcept {
	return impl_->enqueue(Role::Server, [&] { return "DISPATCH\t" + token(io) + "\t" + std::to_string(at); });
}

bool Journal::complete(std::string_view io, uint64_t at, Outcome outcome) noexcept {
	return impl_->enqueue(Role::Server, [&] {
		return "COMPLETE\t" + token(io) + "\t" + std::to_string(at) + "\t" + status(outcome);
	});
}

bool Journal::complete_write(std::string_view io, uint64_t at, Outcome outcome, uint64_t written) noexcept {
	return impl_->enqueue(Role::Server, [&] {
		check(written > 0);
		return "COMPLETE_WRITE\t" + token(io) + "\t" + std::to_string(at) + "\t" + status(outcome) + "\t" +
		       std::to_string(written);
	});
}

bool Journal::writeback(std::string_view io, std::string_view id, uint64_t dirty, uint64_t writeback) noexcept {
	return impl_->enqueue(Role::Server, [&] {
		check(dirty > 0 && dirty <= writeback);
		return "WRITEBACK\t" + token(io) + "\t" + token(id) + "\t" + std::to_string(dirty) + "\t" +
		       std::to_string(writeback);
	});
}

bool Journal::merged_ack(std::string_view io, RequestRef member, std::string_view projection, uint64_t at,
                         Outcome outcome) noexcept {
	return impl_->enqueue(Role::Server, [&] {
		return "MERGED_ACK\t" + token(io) + "\t" + token(member.request_id) + "\t" +
		       std::to_string(member.attempt) + "\t" + token(projection) + "\t" + std::to_string(at) + "\t" +
		       status(outcome);
	});
}

bool Journal::durable(std::string_view io, uint64_t first, uint64_t last) noexcept {
	return impl_->enqueue(Role::Server, [&] {
		return "DURABLE\t" + token(io) + "\t" + std::to_string(first) + "\t" + std::to_string(last);
	});
}

bool Journal::ack(std::string_view io, uint64_t at, Outcome outcome, std::span<const std::string_view> parts) noexcept {
	return impl_->enqueue(Role::Server, [&] {
		return "ACK\t" + token(io) + "\t" + std::to_string(at) + "\t" + status(outcome) + names(parts);
	});
}

bool Journal::commit(const Commit& c) noexcept {
	return impl_->enqueue(Role::Client, [&] { return "COMMIT\t" + commit_fields(c); });
}

bool Journal::multipart(const Commit& c, const ObjectKey& key, uint64_t offset, uint64_t length, Outcome complete,
                        Outcome metadata) noexcept {
	return impl_->enqueue(Role::Client, [&] {
		return "MULTIPART\t" + object_fields(key) + "\t" + std::to_string(offset) + "\t" +
		       std::to_string(length) + "\t" + status(complete) + "\t" + status(metadata) + "\t" +
		       commit_fields(c);
	});
}

bool Journal::checkpoint(const Checkpoint& c) noexcept {
	return impl_->enqueue(Role::Trainer, [&] {
		return "CHECKPOINT\t" + token(c.id) + "\t" + std::to_string(c.generation) + "\t" + token(c.shard) +
		       "\t" + token(c.future) + "\t" + std::to_string(c.job_attempt) + "\t" + std::to_string(c.step) +
		       "\t" + std::to_string(c.rank);
	});
}

bool Journal::join(std::string_view id, uint64_t generation, uint64_t first, uint64_t last, Outcome outcome) noexcept {
	Impl::Join joined{id, generation, last};
	return impl_->enqueue(
	        Role::Trainer,
	        [&] {
		        return "JOIN\t" + token(id) + "\t" + std::to_string(generation) + "\t" + std::to_string(first) +
		               "\t" + std::to_string(last) + "\t" + status(outcome);
	        },
	        outcome == Outcome::Satisfied && first && first <= last ? &joined : nullptr);
}

bool Journal::claim_join(std::string_view future, uint64_t generation, std::string_view boot,
                         uint64_t now_ns) noexcept {
	if (!generation || impl_->pid != getpid() || impl_->boot != boot)
		return false;
	try {
		std::lock_guard lock(impl_->mutex);
		if (impl_->closed || impl_->lost || impl_->joined_generation != generation ||
		    impl_->joined_future != future || impl_->joined_end_ns > now_ns)
			return false;
		impl_->joined_generation = 0;
		return true;
	} catch (...) {
		++impl_->lost;
		return false;
	}
}

bool Journal::checkpoint_kernel(std::string_view binding) noexcept {
	return impl_->enqueue(Role::Trainer, [&] { return "GPU_KERNEL\t" + std::string(binding); });
}

bool Journal::flush() {
	return impl_->drain(false);
}
bool Journal::seal() {
	return impl_->drain(true);
}
uint64_t Journal::dropped() const noexcept {
	return impl_->lost.load();
}

}  // namespace etrace::storage

namespace etrace::storage {
namespace {
std::string reference(DeviceRef ref) {
	check(ref.generation > 0);
	return token(ref.id) + "\t" + std::to_string(ref.generation);
}
}  // namespace

bool Journal::target_threefs(const TargetBinding& b, const Request& req, std::string_view target,
                             std::string_view cluster, std::string_view node, std::string_view chunk,
                             std::string_view chain, std::string_view version) noexcept {
	return impl_->enqueue(Role::Server, [&] {
		check(req.attempt && b.target_generation && b.device_generation && (req.operation == Operation::Write || !b.buffered));
		return "TARGET\t" + token(b.id) + "\t" + token(req.request_id) + "\t" + std::to_string(req.attempt) +
		       "\t" + token(target) + "\t" + token(b.device) + "\t" + std::to_string(b.device_generation) +
		       "\t" + std::to_string(b.target_generation) + "\t" + token(b.fragment) + "\t" + token(b.role) +
		       "\t" + std::to_string(req.offset) + "\t" + std::to_string(req.length) +
		       (req.operation == Operation::Write ? "\tWRITE\t" : "\tREAD\t") + std::to_string(b.buffered) +
		       "\t" + optional_token(b.retry_of) + "\t" + std::to_string(b.backoff_ns) + "\t" + token(cluster) +
		       "\t" + token(node) + "\t" + token(chunk) + "\t" + token(chain) + "\t" + token(version);
	});
}

bool Journal::dirty(std::string_view target, DeviceRef page, uint64_t offset, uint64_t length, uint64_t at) noexcept {
	return impl_->enqueue(Role::Server, [&] {
		return "DIRTY\t" + token(target) + "\t" + reference(page) + "\t" + std::to_string(offset) + "\t" +
		       std::to_string(length) + "\t" + std::to_string(at);
	});
}

bool Journal::page_writeback(std::string_view target, DeviceRef page, std::string_view writeback, uint64_t at) noexcept {
	return impl_->enqueue(Role::Server, [&] {
		return "PAGE_WRITEBACK\t" + token(target) + "\t" + reference(page) + "\t" + token(writeback) +
		       "\t" + std::to_string(at);
	});
}

bool Journal::submit_bio(DeviceRef bio, uint64_t offset, uint64_t length, uint64_t at,
                         std::span<const std::string_view> targets) noexcept {
	return impl_->enqueue(Role::Server, [&] {
		check(!targets.empty() && length && at);
		return "BIO_SUBMIT\t" + reference(bio) + "\t" + std::to_string(offset) + "\t" +
		       std::to_string(length) + "\t" + std::to_string(at) + names(targets);
	});
}

bool Journal::submit_pages(DeviceRef bio, uint64_t offset, uint64_t length, uint64_t at,
                           std::span<const DeviceRef> pages, DeviceRef device) noexcept {
	return impl_->enqueue(Role::Server, [&] {
		check(!pages.empty() && pages.size() <= 64 && length && at);
		auto fields = device.id.empty() && !device.generation ? std::string("BIO_PAGES\t")
		                                                      : "DEVICE_PAGES\t" + reference(device) + "\t";
		fields += reference(bio) + "\t" + std::to_string(offset) + "\t" + std::to_string(length) + "\t" +
		          std::to_string(at);
		for (const auto& page : pages)
			fields += "\t" + reference(page);
		return fields;
	});
}

bool Journal::dispatch_bio(DeviceRef bio, uint64_t at) noexcept {
	return impl_->enqueue(Role::Server, [&] {
		return "BIO_DISPATCH\t" + reference(bio) + "\t" + std::to_string(at);
	});
}

bool Journal::end_bio(DeviceRef bio, uint64_t at, Outcome outcome, uint64_t transferred) noexcept {
	return impl_->enqueue(Role::Server, [&] {
		check((outcome == Outcome::Satisfied) == (transferred != 0));
		return "BIO_END\t" + reference(bio) + "\t" + std::to_string(at) + "\t" + status(outcome) +
		       "\t" + std::to_string(transferred);
	});
}

bool Journal::flush_target(std::string_view target, uint64_t begin, uint64_t end) noexcept {
	return impl_->enqueue(Role::Server, [&] {
		return "FLUSH\t" + token(target) + "\t" + std::to_string(begin) + "\t" + std::to_string(end);
	});
}

bool Journal::confirm(std::string_view target, uint64_t at) noexcept {
	return impl_->enqueue(Role::Server, [&] {
		return "CONFIRM\t" + token(target) + "\t" + std::to_string(at);
	});
}
}  // namespace etrace::storage
