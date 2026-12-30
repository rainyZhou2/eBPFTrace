#include "recorder/history_internal.h"

#include <fcntl.h>
#include <unistd.h>

#include <algorithm>
#include <format>

#include "platform/hex.h"
#include "recorder/validate.h"

namespace etrace::recorder {
using namespace std::chrono;
namespace {
std::vector<fs::path> listing(const fs::path& dir) {
	std::vector<fs::path> files;
	for (const auto& item : fs::directory_iterator(dir)) {
		validation::check(fs::is_regular_file(item.symlink_status()), "invalid recorder directory entry");
		validation::limit(files.size() < 262144, "recorder file count exceeded");
		files.push_back(item.path());
	}
	std::ranges::sort(files);
	return files;
}
bool valid_segment(const std::string& id) {
	return id.size() == 41 && id[20] == '-' &&
	       id.substr(0, 20).find_first_not_of("0123456789") == std::string::npos &&
	       id.substr(21).find_first_not_of("0123456789") == std::string::npos;
}
void check_owner(const pb::CaptureMetadata& metadata, const pb::CaptureMetadata& expected) {
	validation::metadata(metadata);
	validation::check(metadata.tenant() == expected.tenant() && metadata.job_id() == expected.job_id() &&
	                          metadata.host_id() == expected.host_id(),
	                  "recorder scope mismatch");
	check_id(metadata.incident_id());
	check_id(metadata.request_id());
}
}  // namespace

void History::Impl::quarantine(const fs::path& path) {
	const auto dir = options.state_dir / "quarantine";
	fs::rename(path, dir / (random_hex(16) + ".bad"));
	io::sync_dir(dir);
	io::sync_dir(path.parent_path());
	++counters.quarantined;
	gaps.insert("recovery_quarantine");
}
void History::Impl::restore_incidents() {
	for (const auto& path : listing(options.state_dir / "incidents")) {
		if (path.extension() == ".partial") {
			quarantine(path);
			continue;
		}
		validation::check(path.extension() == ".etrace", "invalid incident filename");
		ArchiveReader reader(path);
		const auto& meta = reader.metadata();
		check_owner(meta, identity);
		validation::check(meta.revision() == 1 && archive(meta.incident_id()) == path,
		                  "incident filename mismatch");
		published.emplace(meta.incident_id(),
		                  Publication{meta.request_id(), same_scope(meta), 1, reader.id(), reader.followup()});
		restore_revision(reader);
		counters.archive_bytes += fs::file_size(path);
	}
}
void History::Impl::restore_revisions() {
	for (auto& [id, previous] : published) {
		std::string revision_scope = previous.same_scope ? scope : std::string{};
		while (previous.revision < 32) {
			const auto path = revision_path(id, previous.revision + 1);
			if (fs::exists(path.string() + ".partial"))
				quarantine(path.string() + ".partial");
			if (!fs::exists(path))
				break;
			ArchiveReader reader(path);
			const auto& meta = reader.metadata();
			// Externally installed revisions have their own retention owner.
			if (meta.archive_uuid() != internal::revision_uuid(previous.digest)) {
				revisions.erase(id);
				break;
			}
			check_owner(meta, identity);
			if (revision_scope.empty())
				revision_scope = scope_key(ArchiveReader(archive(id)).metadata());
			validation::check(
			        meta.incident_id() == id && meta.revision() == previous.revision + 1 &&
			                meta.request_id() == previous.request_id && scope_key(meta) == revision_scope &&
			                !meta.parent_digests().empty() &&
			                meta.parent_digests(meta.parent_digests_size() - 1) == previous.digest,
			        "invalid incident revision chain");
			++previous.revision;
			previous.digest = reader.id();
			previous.followup = reader.followup();
			restore_revision(reader);
			counters.archive_bytes += fs::file_size(path);
		}
	}
}
void History::Impl::restore_withdrawals() {
	for (const auto& path : listing(options.state_dir / "withdrawals")) {
		if (path.extension() == ".tmp") {
			quarantine(path);
			continue;
		}
		internal::Pin record;
		internal::load(path, record, 65536);
		const auto& meta = record.metadata();
		check_owner(meta, identity);
		const auto& id = meta.incident_id();
		validation::check(path.filename() == id + ".cancel" && record.sealed() && record.segments().empty(),
		                  "invalid cancellation receipt");
		if (published.contains(id)) {
			validation::check(published.at(id).request_id == meta.request_id(),
			                  "cancellation scope mismatch");
			io::remove(path);
			continue;
		}
		validation::limit(withdrawals.size() < max_withdrawals, "cancellation receipt budget exhausted");
		withdrawals.emplace(id, Publication{meta.request_id(), same_scope(meta)});
	}
}
void History::Impl::restore_pins() {
	for (const auto& path : listing(options.state_dir / "pins")) {
		if (path.extension() == ".tmp") {
			quarantine(path);
			continue;
		}
		internal::Pin pin;
		internal::load(path, pin, 8 << 20);
		auto& meta = *pin.mutable_metadata();
		check_owner(meta, identity);
		const auto id = meta.incident_id();
		validation::check(path.filename() == id + ".pin" && pin.begin_ns() <= meta.trigger_monotonic_ns() &&
		                          meta.trigger_monotonic_ns() <= pin.end_ns(),
		                  "invalid persistent pin");
		if (withdrawals.contains(id)) {
			const auto& receipt = withdrawals.at(id);
			validation::check(
			        receipt.request_id == meta.request_id() && receipt.same_scope == same_scope(meta),
			        "cancelled pin identity conflict");
			io::remove(path);
			continue;
		}
		for (const auto& segment : pin.segments())
			validation::check(valid_segment(segment), "invalid pin segment");
		if (published.contains(id)) {
			ArchiveReader reader(archive(id));
			validation::check(reader.metadata().archive_uuid() == meta.archive_uuid(),
			                  "published pin conflict");
			io::remove(path);
			continue;
		}
		validation::limit(pins.size() < 32, "pin count exceeded");
		pins.emplace(id, std::move(pin));
	}
}
void History::Impl::restore_segments() {
	for (const auto& path : listing(options.state_dir / "history")) {
		const bool open = path.extension() == ".active";
		validation::check(valid_segment(path.stem()) && (open || path.extension() == ".seg"),
		                  "invalid segment name");
		internal::Segment segment;
		std::vector<std::string> digests;
		uint64_t valid;
		try {
			valid = internal::scan(
			        path, options.segment_bytes, open, [&](const internal::Record& record, uint64_t end) {
				        validation::check(record.writer() < writer, "invalid writer generation");
				        segment.remember(record, end);
				        digests.push_back(record.entry().sha256());
			        });
		} catch (const InvalidArchive&) {
			quarantine(path);
			continue;
		}
		if (!valid) {
			quarantine(path);
			continue;
		}
		if (open) {
			auto file = io::open(path, O_RDWR);
			const auto size = file.size();
			if (size > valid) {
				auto tail = file.read(valid, size - valid);
				io::replace(options.state_dir / "quarantine" / (random_hex(16) + ".tail"), tail);
				++counters.quarantined;
				gaps.insert("uncommitted_tail");
				if (::ftruncate(file.get(), static_cast<off_t>(valid)))
					io::fail("truncate uncommitted tail");
				file.sync();
			}
			auto dir = io::parent(path);
			io::publish(dir.get(), path.filename(), segment.id + ".seg");
		}
		validation::limit(segment.keys.size() + committed.size() <= 262144, "too many history keys");
		if (!revisions.empty())
			internal::scan(path.parent_path() / (segment.id + ".seg"), options.segment_bytes, false,
			               [&](const auto& record, uint64_t) { observe_late(record); });
		for (size_t i = 0; i < segment.keys.size(); ++i)
			validation::check(committed.emplace(segment.keys[i], digests[i]).second,
			                  "duplicate history record");
		counters.history_bytes += valid;
		seq = std::max(seq, segment.last_seq);
		counters.archived += segment.keys.size();
		extend(segment);
		segments.push_back(std::move(segment));
	}
}
void History::Impl::restore_wal() {
	for (const auto& path : listing(options.state_dir / "wal")) {
		if (path.extension() == ".tmp") {
			quarantine(path);
			continue;
		}
		validation::check(path.filename() == "pending", "invalid recorder WAL entry");
		internal::Record record;
		try {
			internal::load(path, record, options.wal_bytes);
			validation::check(is_lower_hex(record.scope_key(), 64) && record.writer() < writer &&
			                          record.ingest_seq() &&
			                          record.entry().sha256() == io::digest(record.body()),
			                  "invalid WAL commit key");
			validation::frame(record.entry(), record.body().size(), {});
			validation::payload(record.entry(), record.body(), identity, {});
		} catch (const InvalidArchive&) {
			quarantine(path);
			continue;
		}
		auto found = committed.find(internal::key(record));
		if (found != committed.end()) {
			if (found->second != record.entry().sha256()) {
				++counters.conflicts;
				quarantine(path);
				continue;
			}
			++counters.duplicates;
		} else {
			record.mutable_entry()->set_segment_id(
			        std::format("{:020}-{:020}", writer, record.ingest_seq()));
			auto raw = internal::encode(record);
			validation::limit(raw.size() + internal::commit_bytes <= options.segment_bytes,
			                  "pending WAL larger than configured segment");
			deliver(record, raw);
			rotate();
		}
		io::remove(path);
	}
}
void History::Impl::expire() {
	const auto cutoff = fs::file_time_type::clock::now() - options.archive_ttl;
	for (auto it = withdrawals.begin(); it != withdrawals.end();) {
		const auto path = options.state_dir / "withdrawals" / (it->first + ".cancel");
		if (fs::last_write_time(path) >= cutoff || publishing == it->first || pins.contains(it->first)) {
			++it;
			continue;
		}
		io::remove(path);
		it = withdrawals.erase(it);
	}
	for (auto it = published.begin(); it != published.end();) {
		auto path = archive(it->first);
		if (fs::last_write_time(path) >= cutoff || publishing == it->first || pins.contains(it->first)) {
			++it;
			continue;
		}
		revisions.erase(it->first);
		while (it->second.revision > 1) {
			const auto revision = revision_path(it->first, it->second.revision);
			const auto bytes = fs::file_size(revision);
			io::remove(revision);
			counters.archive_bytes -= bytes;
			--it->second.revision;
		}
		const auto size = fs::file_size(path);
		io::remove(path);
		counters.archive_bytes -= size;
		it = published.erase(it);
	}
}
void History::Impl::recover() {
	const auto& dir = options.state_dir;
	internal::Generation state;
	const auto file = dir / "generation";
	if (fs::exists(file)) {
		internal::load(file, state, 16384);
		validation::check(state.tenant() == identity.tenant() && state.job_id() == identity.job_id() &&
		                          state.host_id() == identity.host_id() && state.writer() < UINT64_MAX,
		                  "state directory belongs to a different recorder");
		if (state.boot_id() != identity.boot_id())
			gaps.insert("boot_changed");
	} else {
		for (const char* area : {"pins", "history", "incidents", "wal"})
			validation::check(fs::is_empty(dir / area), "missing recorder generation");
	}
	if (fs::exists(dir / "generation.tmp"))
		quarantine(dir / "generation.tmp");
	writer = state.writer() + 1;
	state.set_writer(writer);
	state.set_boot_id(identity.boot_id());
	state.set_tenant(identity.tenant());
	state.set_job_id(identity.job_id());
	state.set_host_id(identity.host_id());
	auto raw = internal::encode(state);
	io::replace(file, raw);
	counters.write_bytes += raw.size();
	restore_incidents();
	restore_revisions();
	restore_withdrawals();
	restore_pins();
	restore_segments();
	restore_wal();
	// A crash can occur after the WAL or segment commit but before the pin extension.
	for (auto& [_, pin] : pins) {
		if (pin.sealed() || same_scope(pin.metadata()))
			continue;
		pin.set_sealed(true);
		auto& meta = *pin.mutable_metadata();
		meta.set_interrupted(true);
		meta.add_gaps("post_window_interrupted");
		persist(pin);
	}
	expire();
	gc(0);
	check_space(options.segment_bytes);
}
}  // namespace etrace::recorder
