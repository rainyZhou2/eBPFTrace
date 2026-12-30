#include "recorder/segment.h"

#include <fcntl.h>

#include "platform/hex.h"
#include "recorder/validate.h"

namespace etrace::recorder::internal {
namespace {
using validation::check;
constexpr uint64_t prefix = 48;
constexpr uint64_t max_record = (8 << 20) + 16384;

std::string marker(uint64_t committed, std::string_view encoded) {
	std::string data = "ETDONE01";
	io::put(data, committed, 8);
	return data + io::digest(data + std::string(encoded.substr(0, prefix)));
}
void decode(std::string_view bytes, google::protobuf::Message& message) {
	check(bytes.size() >= prefix && bytes.starts_with("ETHIST01") && io::get(bytes, 8, 8) == bytes.size() - prefix,
	      "invalid history file length");
	auto raw = bytes.substr(prefix);
	check(io::digest(raw) == bytes.substr(16, 32), "history digest mismatch");
	validation::parse(message, raw);
}
}  // namespace

Key key(const Record& record) {
	const auto& e = record.entry();
	return {record.scope_key(), e.session_id(), e.stream_id(), e.batch_or_object_id()};
}
void Segment::remember(const Record& record, uint64_t committed) {
	if (!bytes) {
		id = record.entry().segment_id();
		boot = record.boot_id();
		process = record.process_generation();
		run = record.run_id();
		scope = record.scope_key();
		session = record.entry().session_id();
		first_seq = record.ingest_seq();
		start = record.monotonic_ns();
	}
	check(id == record.entry().segment_id() && boot == record.boot_id() && process == record.process_generation() &&
	              run == record.run_id() && session == record.entry().session_id() && scope == record.scope_key() &&
	              end <= record.monotonic_ns() && record.ingest_seq() &&
	              (!last_seq || record.ingest_seq() - 1 == last_seq),
	      "history segment discontinuity");
	end = record.monotonic_ns();
	last_seq = record.ingest_seq();
	bytes = committed;
	keys.push_back(key(record));
}
std::string encode(const google::protobuf::Message& message) {
	auto raw = message.SerializeAsString();
	std::string out = "ETHIST01";
	io::put(out, raw.size(), 8);
	out += io::digest(raw);
	out += raw;
	return out;
}
void load(const std::filesystem::path& path, google::protobuf::Message& message, uint64_t max_bytes) {
	auto file = io::open(path, O_RDONLY);
	auto size = file.size();
	check(size <= max_bytes && size <= max_record, "history file too large");
	decode(file.read(0, size), message);
}
void commit(const std::filesystem::path& path, uint64_t offset, std::string_view encoded) {
	auto file = io::open(path, O_WRONLY | O_APPEND | (offset ? 0 : O_CREAT | O_EXCL));
	check(file.size() == offset, "active segment changed");
	file.write(encoded);
	file.sync();
	file.write(marker(offset + encoded.size() + commit_bytes, encoded));
	file.sync();
	if (!offset)
		io::sync_dir(path.parent_path());
}
uint64_t scan(const std::filesystem::path& path, uint64_t max_bytes, bool active, const Visitor& visit) {
	auto file = io::open(path, O_RDONLY);
	const auto size = file.size();
	check(size <= max_bytes && (size > 0 || active), "segment size out of bounds");
	uint64_t pos = 0;
	while (pos < size) {
		const auto remaining = size - pos;
		if (remaining < prefix + commit_bytes && active)
			break;
		check(remaining >= prefix + commit_bytes, "truncated segment");
		auto head = file.read(pos, prefix);
		const auto length = io::get(head, 8, 8);
		check(head.starts_with("ETHIST01") && length <= max_record - prefix, "invalid record prefix");
		if (length > remaining - prefix - commit_bytes && active)
			break;
		check(length <= remaining - prefix - commit_bytes, "truncated record");
		const auto end = pos + prefix + length + commit_bytes;
		if (file.read(end - commit_bytes, commit_bytes) != marker(end, head)) {
			if (active && end == size)
				break;
			throw InvalidArchive("invalid segment commit");
		}
		Record record;
		decode(head + file.read(pos + prefix, length), record);
		const auto& entry = record.entry();
		validation::frame(entry, record.body().size(), {});
		check(is_lower_hex(record.scope_key(), 64) && entry.stored_len() == record.body().size() &&
		              entry.raw_len() == entry.stored_len() && entry.sha256() == io::digest(record.body()) &&
		              entry.segment_id() == path.stem() && record.ingest_seq() == entry.first_seq() &&
		              record.ingest_seq() == entry.last_seq(),
		      "invalid history record");
		visit(record, end);
		pos = end;
	}
	return pos;
}
}  // namespace etrace::recorder::internal
