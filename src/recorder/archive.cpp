#include "recorder/archive.h"

#include <fcntl.h>
#include <openssl/evp.h>
#include <unistd.h>

#include <algorithm>
#include <set>
#include <tuple>
#include <utility>

#include "platform/hex.h"
#include "recorder/io.h"
#include "recorder/validate.h"

namespace etrace::recorder {
namespace {
using validation::check;
using validation::limit;
constexpr size_t header_size = 32, frame_size = 64, footer_size = 96;
constexpr auto max_limits = ReaderLimits{};

void validate_limits(const ReaderLimits& limits) {
	limit(limits.archive_bytes <= max_limits.archive_bytes && limits.index_bytes <= max_limits.index_bytes &&
	              limits.frames <= max_limits.frames && limits.frame_bytes <= max_limits.frame_bytes &&
	              limits.window_bytes <= max_limits.window_bytes && limits.events <= max_limits.events,
	      "limits exceed archive v1 ceiling");
}

class Digest {
public:
	Digest() {
		if (!ctx_ || EVP_DigestInit_ex(ctx_.get(), EVP_sha256(), nullptr) != 1)
			throw Error("archive digest initialization failed");
	}
	void update(std::string_view bytes) {
		if (EVP_DigestUpdate(ctx_.get(), bytes.data(), bytes.size()) != 1)
			throw Error("archive digest update failed");
	}
	std::string finish() {
		std::string result(32, '\0');
		if (EVP_DigestFinal_ex(ctx_.get(), reinterpret_cast<unsigned char*>(result.data()), nullptr) != 1)
			throw Error("archive digest finalization failed");
		return result;
	}

private:
	std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)> ctx_{EVP_MD_CTX_new(), EVP_MD_CTX_free};
};

std::string header() {
	std::string out = "ETRACE01";
	io::put(out, 1, 2);
	out.resize(header_size, '\0');
	return out;
}
std::string frame_header(uint16_t kind, bool required, uint64_t ordinal, uint64_t size, std::string_view hash) {
	std::string out;
	io::put(out, kind, 2);
	io::put(out, required, 2);
	io::put(out, frame_size, 4);
	io::put(out, ordinal, 8);
	io::put(out, size, 8);
	io::put(out, size, 8);
	out += hash;
	return out;
}
std::string frame_header(const pb::FrameEntry& frame) {
	return frame_header(frame.kind(), frame.required(), frame.ordinal(), frame.raw_len(), frame.sha256());
}

struct Contents {
	bool samples = false, facts = false;
	std::set<std::string> segments;
	std::vector<std::string> windows;
	std::set<std::tuple<std::string, std::string, uint64_t, int, std::string>> keys;
	void add(const pb::FrameEntry& entry) {
		check(keys.emplace(entry.session_id(), entry.stream_id(), entry.generation(), entry.kind(),
		                   entry.batch_or_object_id())
		              .second,
		      "duplicate archive frame");
		const auto kind = entry.kind();
		if (!entry.segment_id().empty())
			segments.insert(entry.segment_id());
		if (kind == pb::WINDOW_INPUT || kind == pb::IMPACT_REPLAY)
			windows.push_back(entry.batch_or_object_id());
		samples |= kind == pb::BATCH || kind == pb::OPEN_WAIT_SNAPSHOT;
		facts |= kind == pb::FACT_BATCH || kind == pb::WINDOW_INPUT || kind == pb::IMPACT_REPLAY;
	}
	void verify(const pb::CaptureMetadata& meta, const pb::ArchiveIndex& index) const {
		check(meta.archive_uuid() == index.archive_uuid() && meta.tenant() == index.tenant() &&
		              meta.job_id() == index.job_id() && meta.run_id() == index.run_id() &&
		              std::ranges::equal(index.expected_sources(), meta.expected_sources()) &&
		              std::ranges::equal(index.parent_digests(), meta.parent_digests()) &&
		              std::ranges::equal(index.window_ids(), meta.window_ids()) &&
		              std::ranges::equal(index.segment_ids(), meta.segment_ids()) &&
		              std::ranges::equal(windows, meta.window_ids()) &&
		              std::ranges::equal(segments, meta.segment_ids()) &&
		              meta.profile_only() == (samples && !facts),
		      "archive directory metadata mismatch");
	}
};
}  // namespace

struct ArchiveReader::Impl {
	io::File file;
	std::span<const char> borrowed;
	Checkpoint checkpoint;
	ReaderLimits limits;
	pb::CaptureMetadata meta;
	pb::ArchiveIndex index;
	std::string id;
	std::vector<uint16_t> unknown;
	uint64_t size;

	Impl(io::File input, std::span<const char> data, Checkpoint callback, ReaderLimits options)
	    : file(std::move(input)),
	      borrowed(data),
	      checkpoint(std::move(callback)),
	      limits(options),
	      size(file.get() >= 0 ? file.size() : borrowed.size()) {
		validate_limits(limits);
		limit(size <= limits.archive_bytes, "archive exceeds size limit");
		check(size >= header_size + footer_size + 2 * frame_size, "truncated archive");
		verify();
	}

	std::string bytes(uint64_t offset, uint64_t length) const {
		if (checkpoint)
			checkpoint();
		check(offset <= size && length <= size - offset, "offset outside archive");
		if (file.get() >= 0)
			return file.read(offset, length);
		return {borrowed.data() + offset, static_cast<size_t>(length)};
	}

	std::string read(const pb::FrameEntry& entry) const {
		check(bytes(entry.offset(), frame_size) == frame_header(entry), "frame header mismatch");
		auto raw = bytes(entry.offset() + frame_size, entry.stored_len());
		check(io::digest(raw) == entry.sha256(), "frame digest mismatch");
		return raw;
	}

	void verify() {
		const auto head = bytes(0, header_size);
		check(head.substr(0, 10) == header().substr(0, 10) && head.substr(12) == header().substr(12),
		      "unsupported archive header");
		const auto footer = bytes(size - footer_size, footer_size);
		check(footer.starts_with("ETEND001") && io::get(footer, 24, 8) == size, "invalid footer");
		const auto offset = io::get(footer, 8, 8);
		const auto length = io::get(footer, 16, 8);
		check(offset >= header_size && offset <= size - footer_size && length == size - footer_size - offset &&
		              length >= frame_size,
		      "invalid index bounds");
		limit(length - frame_size <= limits.index_bytes, "index too large");
		const auto directory = bytes(offset, length);
		check(io::digest(directory) == footer.substr(32, 32), "index digest mismatch");
		const auto body = std::string_view(directory).substr(frame_size);
		validation::parse(index, body, limits);
		check(index.frames_size() > 0 && directory.substr(0, frame_size) ==
		                                         frame_header(pb::ARCHIVE_INDEX, true, index.frames_size() + 1,
		                                                      body.size(), io::digest(body)),
		      "invalid directory frame");
		uint64_t pos = header_size, ordinal = 0;
		const pb::FrameEntry* metadata = nullptr;
		Contents contents;
		for (const auto& entry : index.frames()) {
			check(entry.ordinal() == ++ordinal && entry.offset() == pos && entry.sha256().size() == 32 &&
			              entry.raw_len() == entry.stored_len() && frame_size <= offset - pos &&
			              entry.stored_len() <= offset - pos - frame_size,
			      "invalid directory entry");
			validation::frame(entry, entry.stored_len(), limits);
			contents.add(entry);
			if (entry.kind() == pb::CAPTURE_METADATA) {
				check(!metadata && entry.required(), "duplicate or optional capture metadata");
				metadata = &entry;
			} else if (!pb::FrameKind_IsValid(entry.kind())) {
				unknown.push_back(static_cast<uint16_t>(entry.kind()));
			}
			pos += frame_size + entry.stored_len();
		}
		check(pos == offset && metadata, "incomplete archive directory");
		validation::parse(meta, read(*metadata), limits);
		validation::metadata(meta);
		check(metadata->batch_or_object_id() == meta.archive_uuid(), "metadata ID mismatch");
		contents.verify(meta, index);
		Digest prefix;
		prefix.update(head);
		for (const auto& entry : index.frames()) {
			auto raw = read(entry);
			prefix.update(frame_header(entry));
			prefix.update(raw);
			validation::payload(entry, raw, meta, limits, &index);
		}
		prefix.update(directory);
		check(prefix.finish() == footer.substr(64) && (file.get() < 0 || file.size() == size),
		      "archive prefix digest mismatch");
		id = io::hex(footer.substr(64));
	}
};

ArchiveReader::ArchiveReader(const std::filesystem::path& path, Checkpoint callback, ReaderLimits limits)
    : impl_(std::make_unique<Impl>(io::open(path, O_RDONLY), std::span<const char>{}, std::move(callback), limits)) {}
ArchiveReader::ArchiveReader(const std::string& path, Checkpoint callback, ReaderLimits limits)
    : ArchiveReader(std::filesystem::path(path), std::move(callback), limits) {}
ArchiveReader::ArchiveReader(const char* path, Checkpoint callback, ReaderLimits limits)
    : ArchiveReader(std::filesystem::path(path ? path : ""), std::move(callback), limits) {}
ArchiveReader::ArchiveReader(int fd, Checkpoint callback, ReaderLimits limits)
    : impl_(std::make_unique<Impl>(io::duplicate(fd), std::span<const char>{}, std::move(callback), limits)) {}
ArchiveReader::ArchiveReader(std::span<const char> bytes, Checkpoint callback, ReaderLimits limits)
    : impl_(std::make_unique<Impl>(io::File{}, bytes, std::move(callback), limits)) {}
ArchiveReader::~ArchiveReader() = default;
ArchiveReader::ArchiveReader(ArchiveReader&&) noexcept = default;
ArchiveReader& ArchiveReader::operator=(ArchiveReader&&) noexcept = default;
const pb::CaptureMetadata& ArchiveReader::metadata() const {
	return impl_->meta;
}
const pb::ArchiveIndex& ArchiveReader::index() const {
	return impl_->index;
}
const std::string& ArchiveReader::id() const {
	return impl_->id;
}
const std::vector<uint16_t>& ArchiveReader::unknown_kinds() const {
	return impl_->unknown;
}
std::string ArchiveReader::followup() const {
	const pb::FrameEntry* summary = nullptr;
	for (const auto& frame : index().frames()) {
		if (frame.kind() != pb::PLAN_JOURNAL || frame.stream_id() != "followup" || !frame.segment_id().empty())
			continue;
		if (summary)
			return "recurrence_unknown";
		summary = &frame;
	}
	if (!summary)
		return {};
	pb::PlanJournal journal;
	validation::parse(journal, read(summary->ordinal()));
	const auto& kind = journal.event_kind();
	if (journal.outcome().empty() && journal.plan_id() == summary->batch_or_object_id() &&
	    (kind == "no_recurrence" || kind == "recurrence_observed" || kind == "recurrence_unknown"))
		return kind;
	return {};
}
std::string ArchiveReader::read(uint64_t ordinal) const {
	check(ordinal && ordinal <= static_cast<uint64_t>(impl_->index.frames_size()), "invalid frame ordinal");
	return impl_->read(impl_->index.frames(static_cast<int>(ordinal - 1)));
}

struct ArchiveWriter::Impl {
	io::File dir;
	std::string name, partial;
	pb::CaptureMetadata meta;
	ReaderLimits limits;
	pb::ArchiveIndex index;
	Contents contents;
	Digest digest;
	io::File file;
	uint64_t offset = 0, index_bytes = 0;
	bool closed = false, published = false;
	BeforeWrite before_write;

	Impl(const std::filesystem::path& path, pb::CaptureMetadata metadata, ReaderLimits options)
	    : dir(io::parent(path)),
	      name(path.filename().string()),
	      partial(name + ".partial"),
	      meta(std::move(metadata)),
	      limits(options) {
		validate_limits(limits);
		if (meta.archive_uuid().empty())
			meta.set_archive_uuid(random_hex(16));
		file = io::File(::openat(dir.get(), partial.c_str(),
		                         O_WRONLY | O_CLOEXEC | O_NOFOLLOW | O_CREAT | O_EXCL, 0600));
	}
	~Impl() {
		if (!published)
			::unlinkat(dir.get(), partial.c_str(), 0);
	}
	void persist(std::string_view bytes) {
		while (!bytes.empty()) {
			const auto size = std::min<size_t>(bytes.size(), 128 << 10);
			if (before_write)
				before_write(size);
			file.write(bytes.substr(0, size));
			bytes.remove_prefix(size);
		}
	}
	void write(std::string_view bytes) {
		limit(bytes.size() <= limits.archive_bytes - offset, "archive too large");
		persist(bytes);
		digest.update(bytes);
		offset += bytes.size();
	}
	void append(pb::FrameEntry entry, std::string_view bytes) {
		validation::frame(entry, bytes.size(), limits);
		limit(static_cast<uint64_t>(index.frames_size()) < limits.frames, "too many frames");
		entry.set_offset(offset);
		entry.set_ordinal(index.frames_size() + 1);
		entry.set_stored_len(bytes.size());
		entry.set_raw_len(bytes.size());
		entry.set_sha256(io::digest(bytes));
		if (entry.session_id().empty())
			entry.set_session_id(meta.session_id());
		index_bytes += entry.ByteSizeLong();
		limit(index_bytes <= limits.index_bytes, "directory too large");
		contents.add(entry);
		write(frame_header(entry));
		write(bytes);
		*index.add_frames() = std::move(entry);
	}
	std::string finish() {
		check(!std::exchange(closed, true), "archive writer closed");
		meta.set_profile_only(contents.samples && !contents.facts);
		meta.mutable_segment_ids()->Assign(contents.segments.begin(), contents.segments.end());
		meta.mutable_window_ids()->Assign(contents.windows.begin(), contents.windows.end());
		validation::metadata(meta);
		index.set_archive_uuid(meta.archive_uuid());
		index.set_tenant(meta.tenant());
		index.set_job_id(meta.job_id());
		index.set_run_id(meta.run_id());
		*index.mutable_parent_digests() = meta.parent_digests();
		*index.mutable_expected_sources() = meta.expected_sources();
		*index.mutable_window_ids() = meta.window_ids();
		*index.mutable_segment_ids() = meta.segment_ids();
		pb::FrameEntry entry;
		entry.set_kind(pb::CAPTURE_METADATA);
		entry.set_stream_id("metadata");
		entry.set_generation(1);
		entry.set_batch_or_object_id(meta.archive_uuid());
		entry.set_required(true);
		append(std::move(entry), meta.SerializeAsString());
		limit(index.ByteSizeLong() <= limits.index_bytes, "directory too large");
		auto body = index.SerializeAsString();
		auto directory =
		        frame_header(pb::ARCHIVE_INDEX, true, index.frames_size() + 1, body.size(), io::digest(body)) +
		        body;
		std::string footer = "ETEND001";
		io::put(footer, offset, 8);
		io::put(footer, directory.size(), 8);
		write(directory);
		limit(footer_size <= limits.archive_bytes - offset, "archive too large");
		io::put(footer, offset + footer_size, 8);
		footer += io::digest(directory);
		const auto id = digest.finish();
		footer += id;
		persist(footer);
		file.sync();
		io::File input(::openat(dir.get(), partial.c_str(), O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK | O_RDONLY));
		ArchiveReader reader(input.get(), {}, limits);
		check(reader.id() == io::hex(id), "archive readback mismatch");
		if (before_write)
			before_write(0);
		io::publish(dir.get(), partial, name);
		published = true;
		return reader.id();
	}
};

ArchiveWriter::ArchiveWriter(const std::filesystem::path& path, pb::CaptureMetadata meta, ReaderLimits limits,
                             BeforeWrite before_write)
    : impl_(std::make_unique<Impl>(path, std::move(meta), limits)) {
	impl_->before_write = std::move(before_write);
	impl_->write(header());
}
ArchiveWriter::~ArchiveWriter() = default;
pb::FrameEntry ArchiveWriter::last_entry() const {
	check(!impl_->index.frames().empty(), "archive writer has no frames");
	return impl_->index.frames(impl_->index.frames_size() - 1);
}
pb::CaptureMetadata& ArchiveWriter::metadata() {
	return impl_->meta;
}
void ArchiveWriter::append(pb::FrameKind kind, std::string_view bytes, const std::string& id, const std::string& stream,
                           uint64_t generation) {
	pb::FrameEntry entry;
	entry.set_kind(kind);
	entry.set_stream_id(stream);
	entry.set_generation(generation);
	entry.set_batch_or_object_id(id);
	entry.set_required(kind != pb::DIAGNOSIS && kind != pb::EXPLANATION_INDEX && kind != pb::REPLAY_RECEIPT);
	append(entry, bytes);
}
void ArchiveWriter::append(const pb::FrameEntry& entry, std::string_view bytes) {
	check(!impl_->closed && entry.kind() != pb::CAPTURE_METADATA, "invalid archive append");
	try {
		impl_->append(entry, bytes);
	} catch (...) {
		impl_->closed = true;
		throw;
	}
}
std::string ArchiveWriter::finish() {
	return impl_->finish();
}

}  // namespace etrace::recorder
