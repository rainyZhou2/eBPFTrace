// SPDX-License-Identifier: Apache-2.0
#include "linux_writeback.h"

#include <bpf/bpf.h>
#include <bpf/libbpf.h>
#include <sys/stat.h>
#include <sys/sysmacros.h>
#include <unistd.h>

#include <array>
#include <bitset>
#include <cerrno>
#include <stdexcept>
#include <vector>

#include "writeback_abi.h"

namespace etrace::storage {
namespace {
void ensure(bool ok) {
	if (!ok)
		throw std::runtime_error("incomplete Linux writeback observation");
}

int descriptor(bpf_object* obj, const char* name) {
	const auto fd = bpf_object__find_map_fd_by_name(obj, name);
	ensure(fd >= 0);
	return fd;
}
}  // namespace

struct LinuxWriteback::Impl {
	struct Write {
		std::string operation, writeback;
		uint64_t file_offset, logical, written;
		std::bitset<64> pages;
	};
	using Link = std::unique_ptr<bpf_link, decltype(&bpf_link__destroy)>;
	Journal& journal;
	const uint64_t tid = (static_cast<uint64_t>(getpid()) << 32) | static_cast<uint32_t>(gettid());
	const long size = sysconf(_SC_PAGESIZE);
	const dev_t device;
	const std::string stable_id;
	const uint64_t generation;
	const uint64_t delta;
	std::unique_ptr<bpf_object, decltype(&bpf_object__close)> object;
	std::vector<Link> probes;
	std::unique_ptr<ring_buffer, decltype(&ring_buffer__free)> ring{nullptr, ring_buffer__free};
	std::vector<Write> writes;
	int writers;
	uint64_t next = 0;
	bool drained = false;

	Impl(Journal& out, std::span<const std::byte> image, dev_t dev, DeviceRef registry, uint64_t shift)
	    : journal(out),
	      device(dev),
	      stable_id(registry.id),
	      generation(registry.generation),
	      delta(shift),
	      object(bpf_object__open_mem(image.data(), image.size(), nullptr), bpf_object__close) {
		ensure(object && size >= 4096 && size <= 65536 && major(device) < 4096 && minor(device) < (1u << 20));
		ensure(!stable_id.empty() && stable_id.size() <= 128 && generation && delta && delta <= INT64_MAX &&
		       !bpf_object__load(object.get()));
		writers = descriptor(object.get(), "writers");
		ring.reset(ring_buffer__new(descriptor(object.get(), "completed"), consume, this, nullptr));
		ensure(bool(ring));
		bpf_program* program;
		bpf_object__for_each_program(program, object.get()) {
			Link link{bpf_program__attach(program), bpf_link__destroy};
			ensure(bool(link));
			probes.push_back(std::move(link));
		}
		ensure(probes.size() == 4);
	}

	void arm(std::string_view op, std::string_view wb, int fd, size_t bytes, off_t offset, uint64_t logical) {
		struct stat file{};
		ensure(!drained && writes.size() < 4096 &&
		       static_cast<uint32_t>(tid) == static_cast<uint32_t>(gettid()) && !op.empty() &&
		       op.size() <= 128 && !wb.empty() && wb.size() <= 128 && offset >= 0 && offset % size == 0 &&
		       bytes && bytes % size == 0 && bytes / size <= 64 && logical <= INT64_MAX - bytes &&
		       !fstat(fd, &file) && S_ISREG(file.st_mode) && file.st_dev == device);
		const auto dev = static_cast<uint32_t>((major(device) << 20) | minor(device));
		etrace_write active{file.st_ino, dev, static_cast<uint32_t>(writes.size()),
		                    static_cast<uint32_t>(size)};
		writes.push_back({std::string(op), std::string(wb), static_cast<uint64_t>(offset), logical, 0, {}});
		ensure(!bpf_map_update_elem(writers, &tid, &active, BPF_NOEXIST));
	}

	static int consume(void* context, void* data, size_t bytes) noexcept {
		try {
			ensure(bytes == sizeof(etrace_bio));
			static_cast<Impl*>(context)->record(*static_cast<const etrace_bio*>(data));
			return 0;
		} catch (...) {
			return -EBADMSG;
		}
	}

	void record(const etrace_bio& event) {
		ensure(event.count && event.count <= etrace_max_vectors && event.submit_ns <= event.complete_ns &&
		       event.complete_ns <= INT64_MAX - delta && next < 4096);
		std::array<DeviceRef, etrace_max_vectors> refs{};
		std::array<std::string, etrace_max_vectors> names;
		uint64_t start = 0;
		for (unsigned i = 0; i < event.count; ++i) {
			const auto& page = event.pages[i];
			auto& write = writes.at(page.file.owner);
			ensure(page.index <= static_cast<uint64_t>(INT64_MAX / size) && page.dirty_ns &&
			       page.dirty_ns <= page.writeback_ns && page.writeback_ns <= event.submit_ns &&
			       page.index * size >= write.file_offset);
			auto displacement = page.index * size - write.file_offset;
			ensure(displacement < write.written && !write.pages.test(displacement / size));
			write.pages.set(displacement / size);
			auto offset = write.logical + displacement;
			if (!i)
				start = offset;
			ensure(offset == start + i * size);
			names[i] =
			        "page-" + std::to_string(page.file.owner) + "-" + std::to_string(displacement / size);
			refs[i] = {names[i], page.dirty_ns};
			ensure(journal.dirty(write.operation, refs[i], offset, size, page.dirty_ns + delta) &&
			       journal.page_writeback(write.operation, refs[i], write.writeback,
			                              page.writeback_ns + delta));
		}
		const auto bytes = event.count * size;
		const auto name = "kernel-bio-" + std::to_string(++next);
		const DeviceRef bio{name, event.submit_ns};
		ensure(journal.submit_pages(bio, start, bytes, event.submit_ns + delta,
		                            std::span(refs).first(event.count), {stable_id, generation}) &&
		       journal.end_bio(bio, event.complete_ns + delta,
		                       event.error ? Outcome::Error : Outcome::Satisfied, event.error ? 0 : bytes));
	}
};

LinuxWriteback::LinuxWriteback(Journal& out, std::span<const std::byte> image, dev_t device, DeviceRef registry,
                               uint64_t delta)
    : impl_(std::make_unique<Impl>(out, image, device, registry, delta)) {}

LinuxWriteback::~LinuxWriteback() {
	if (!impl_->drained)
		(void)impl_->journal.reject();
}

ssize_t LinuxWriteback::write(std::string_view operation, std::string_view writeback, int fd, const void* data,
                              size_t count, off_t offset, uint64_t logical_offset) noexcept {
	auto& s = *impl_;
	const int before = errno;
	bool armed = false;
	try {
		s.arm(operation, writeback, fd, count, offset, logical_offset);
		armed = true;
	} catch (...) {
		(void)s.journal.reject();
	}
	errno = before;
	const auto written = ::pwrite(fd, data, count, offset);
	const int error = errno;
	if (armed) {
		if (bpf_map_delete_elem(s.writers, &s.tid) || written <= 0 || written % s.size)
			(void)s.journal.reject();
		else
			s.writes.back().written = static_cast<uint64_t>(written);
	}
	errno = error;
	return written;
}

bool LinuxWriteback::drain() noexcept {
	auto& s = *impl_;
	try {
		ensure(!s.drained && !s.writes.empty());
		s.drained = true;
		s.probes.clear();
		ensure(ring_buffer__consume(s.ring.get()) > 0);
		uint64_t outstanding = 0;
		ensure(bpf_map_get_next_key(descriptor(s.object.get(), "submitted"), nullptr, &outstanding) < 0 &&
		       errno == ENOENT);
		uint32_t key = 0, lost = 0;
		ensure(!bpf_map_lookup_elem(descriptor(s.object.get(), "losses"), &key, &lost) && !lost);
		for (const auto& write : s.writes)
			ensure(write.written && write.pages.count() == write.written / s.size);
		return !s.journal.dropped();
	} catch (...) {
		return s.journal.reject();
	}
}
}  // namespace etrace::storage
