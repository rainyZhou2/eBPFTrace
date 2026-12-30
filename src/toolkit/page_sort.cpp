#include "toolkit/page_sort.h"

#include <fcntl.h>
#include <algorithm>
#include <cstdio>
#include <queue>
#include "causality/partition/execution.h"
#include "core/causality/facts.h"
#include "platform/digest.h"
#include "recorder/io.h"
#include "toolkit/replay_service.h"

namespace etrace::toolkit {
namespace {
namespace f = causality::v1;
namespace partition = causality::partition;
namespace io = recorder::io;
using causality::key;
using causality::SolveBudget;

constexpr uint64_t work_bytes = 6ULL << 30;
constexpr size_t max_record = 65536;
struct Row {
	f::Event event;
	std::string digest;
};

struct Block {
	uint32_t bytes;
	std::string digest;
};

struct Run {
	uint64_t offset = 0;
	std::vector<Block> blocks;
	std::string data;
	size_t next = 0, cursor = 0;
	Row head;
};

io::File temporary_file() {
	const auto close = [](FILE* file) { std::fclose(file); };
	std::unique_ptr<FILE, decltype(close)> file(std::tmpfile(), close);
	if (!file)
		io::fail("open anonymous sort file");
	return io::File(::fcntl(::fileno(file.get()), F_DUPFD_CLOEXEC, 0));
}

bool ordered(const Row& a, const Row& b) {
	return key(a.event.id()) < key(b.event.id());
}

}  // namespace
struct PageSort::Impl {
	const std::string job;
	SolveBudget budget;
	uint64_t written = 0;
	bool sealed = false;
	Impl(std::string id, const SolveBudget& limits) : job(std::move(id)) {
		budget.stop = limits.stop;
		budget.deadline = limits.deadline;
	}
	std::vector<Row> rows;
	size_t buffered = 0;
	uint64_t duplicates = 0;
	uint64_t remaining = work_bytes;
	io::File spill;
	std::vector<Run> runs;
	void charge(uint64_t size) {
		if (size > remaining)
			throw Limit("offline page I/O budget exhausted");
		remaining -= size;
	}

	uint64_t write(std::string_view data) {
		charge(data.size());
		if (spill.get() < 0)
			spill = temporary_file();
		const auto offset = written;
		spill.write(data);
		written += data.size();
		return offset;
	}

	void flush() {
		if (rows.empty())
			return;
		if (runs.size() >= partition::max_shards)
			throw Limit("offline sort run limit");
		std::sort(rows.begin(), rows.end(), ordered);
		auto& run = runs.emplace_back();
		run.offset = written;
		std::string encoded;
		auto flush_block = [&] {
			run.blocks.push_back({static_cast<uint32_t>(encoded.size()), sha256_hex(encoded)});
			write(encoded);
			encoded.clear();
		};
		for (const auto& row : rows) {
			checkpoint(budget);
			const auto raw = row.event.SerializeAsString();
			if (!encoded.empty() && encoded.size() + raw.size() + row.digest.size() + 5 > max_record)
				flush_block();
			io::put(encoded, raw.size(), 4);
			io::put(encoded, row.digest.size(), 1);
			encoded += row.digest;
			encoded += raw;
		}
		flush_block();
		rows.clear();
		buffered = 0;
	}

	bool advance(Run& run) {
		if (run.cursor == run.data.size()) {
			if (run.next == run.blocks.size())
				return false;
			const auto& block = run.blocks[run.next++];
			charge(block.bytes);
			run.data = spill.read(run.offset, block.bytes);
			if (sha256_hex(run.data) != block.digest)
				throw InvalidInput("offline sort block digest mismatch");
			run.offset += block.bytes;
			run.cursor = 0;
		}
		if (run.data.size() - run.cursor < 5)
			throw InvalidInput("invalid sorted record header");
		const auto length = io::get(run.data, run.cursor, 4), digest = io::get(run.data, run.cursor + 4, 1);
		run.cursor += 5;
		if (length > max_record || digest > 64 || length + digest > run.data.size() - run.cursor)
			throw InvalidInput("invalid sorted record length");
		const auto data = std::string_view(run.data).substr(run.cursor, length + digest);
		run.cursor += data.size();
		run.head.digest = data.substr(0, digest);
		if (!run.head.event.ParseFromArray(data.data() + digest, static_cast<int>(length)) ||
		    !causality::valid(run.head.event.id()) || run.head.event.job_id() != job)
			throw InvalidInput("invalid sorted event");
		return true;
	}
};
PageSort::PageSort(std::string job, const SolveBudget& budget)
    : impl_(std::make_unique<Impl>(std::move(job), budget)) {}
PageSort::~PageSort() = default;
uint64_t PageSort::remaining() const {
	return impl_->remaining;
}
uint64_t PageSort::written() const {
	return impl_->written;
}
uint64_t PageSort::read_bytes() const {
	return work_bytes - impl_->remaining - impl_->written;
}
uint64_t PageSort::write(std::string_view bytes) {
	return impl_->write(bytes);
}
std::string PageSort::read(uint64_t offset, uint64_t size) {
	impl_->charge(size);
	return impl_->spill.read(offset, size);
}
void PageSort::add(f::Event event, std::string wire_digest) {
	auto& state = *impl_;
	checkpoint(state.budget);
	if (state.sealed || !causality::valid(event.id()) || event.job_id() != state.job || wire_digest.size() > 64)
		throw InvalidInput("invalid offline event or sealed page set");
	const auto size = event.ByteSizeLong();
	if (size > max_record)
		throw Limit("offline event too large");
	const auto required = size + wire_digest.size() + 5;
	if (state.rows.size() >= 50000 || state.buffered + required > 16U << 20)
		state.flush();
	state.buffered += required;
	state.rows.push_back({std::move(event), std::move(wire_digest)});
}

uint64_t PageSort::merge(const std::function<void(f::Event&)>& accept) {
	auto& state = *impl_;
	if (state.sealed)
		throw InvalidInput("offline run already merged");
	state.sealed = true;
	std::string digest;
	f::EventId previous;
	auto consume = [&](Row& row) {
		checkpoint(state.budget);
		if (row.digest.empty())
			row.digest = sha256_hex(row.event.SerializeAsString());
		if (key(row.event.id()) == key(previous)) {
			if (row.digest != digest)
				throw InvalidInput("conflicting_event_ids");
			++state.duplicates;
			return;
		}
		previous = row.event.id();
		digest = row.digest;
		accept(row.event);
	};
	if (state.runs.empty()) {
		std::sort(state.rows.begin(), state.rows.end(), ordered);
		for (auto& row : state.rows)
			consume(row);
		state.rows.clear();
	} else {
		state.flush();
		const auto later = [&](size_t a, size_t b) { return ordered(state.runs[b].head, state.runs[a].head); };
		std::priority_queue<size_t, std::vector<size_t>, decltype(later)> heap(later);
		for (size_t i = 0; i < state.runs.size(); ++i)
			if (state.advance(state.runs[i]))
				heap.push(i);
		while (!heap.empty()) {
			const auto i = heap.top();
			heap.pop();
			consume(state.runs[i].head);
			if (state.advance(state.runs[i]))
				heap.push(i);
		}
	}
	std::vector<Row>().swap(state.rows);
	state.runs.clear();
	return state.duplicates;
}
}  // namespace etrace::toolkit
