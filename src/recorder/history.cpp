#include "recorder/history_internal.h"

#include <fcntl.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <cstdio>
#include <format>

#include "platform/hex.h"
#include "recorder/validate.h"

namespace etrace::recorder {
using namespace std::chrono;
namespace {
void ensure_directory(const fs::path& path) {
	auto parent = io::parent(path);
	if (::mkdirat(parent.get(), path.filename().c_str(), 0700)) {
		if (errno != EEXIST)
			io::fail("create private directory");
	} else {
		parent.sync();
	}
	auto dir = io::open(path, O_DIRECTORY | O_RDONLY);
	struct stat st{};
	if (::fstat(dir.get(), &st))
		io::fail("stat state directory");
	if (st.st_uid != geteuid() || (st.st_mode & 0077))
		throw Error("recorder state requires a private owner directory");
}

void configure(const HistoryOptions& o) {
	if (!o.state_dir.is_absolute() || o.segment_bytes < 4096 || o.segment_bytes > (64 << 20) ||
	    o.history_bytes < 2 * o.segment_bytes || o.wal_bytes < o.segment_bytes || o.max_pins == 0 ||
	    o.max_pins > 32 || o.working_bytes < o.segment_bytes || o.archive_bytes < o.segment_bytes ||
	    o.segment_age < 1ms || o.segment_age > 5min || o.history < o.segment_age || o.history > 24h ||
	    o.archive_ttl < 1ms || o.archive_ttl > 24h * 365 || !o.write_bytes_per_second ||
	    o.write_bytes_per_second > (1ULL << 32))
		throw Error("invalid recorder limits");
	for (auto amount : {o.history_bytes, o.archive_bytes, o.wal_bytes, o.working_bytes, o.free_space_floor})
		if (amount > (1ULL << 40))
			throw Error("recorder storage limit out of range");
}
}  // namespace
std::string scope_key(const pb::CaptureMetadata& meta) {
	std::string key = "etrace.recorder.scope.v1";
	for (const auto* value : {&meta.tenant(), &meta.job_id(), &meta.host_id(), &meta.run_id(), &meta.boot_id(),
	                          &meta.process_generation(), &meta.scope(), &meta.inventory_digest()}) {
		io::put(key, value->size(), 8);
		key += *value;
	}
	io::put(key, meta.target_pid(), 4);
	io::put(key, meta.has_rank(), 1);
	if (meta.has_rank())
		io::put(key, meta.rank(), 4);
	return io::hex(io::digest(key));
}
int64_t monotonic_ns() {
	return duration_cast<nanoseconds>(steady_clock::now().time_since_epoch()).count();
}
int64_t unix_ns() {
	return duration_cast<nanoseconds>(system_clock::now().time_since_epoch()).count();
}
void check_id(const std::string& id) {
	if (id.empty() || id.size() > 128 ||
	    id.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-") != id.npos)
		throw Error("invalid incident or request ID");
}
Permit::Permit(std::binary_semaphore& gate) : io_(gate) {
	if (!io_.try_acquire_for(5s))
		throw Error("recorder busy");
}
Permit::~Permit() {
	io_.release();
}

History::Impl::Impl(HistoryOptions opts, pb::CaptureMetadata meta)
    : options(std::move(opts)), identity(std::move(meta)), scope(scope_key(identity)) {
	configure(options);
	identity.set_archive_uuid(random_hex(16));
	validation::metadata(identity);
	const auto& dir = options.state_dir;
	ensure_directory(dir);
	lock = io::open(dir / ".lock", O_CREAT | O_RDWR);
	if (::flock(lock.get(), LOCK_EX | LOCK_NB))
		io::fail("exclusive recorder lock");
	for (const char* area :
	     {"wal", "history", "pins", "incidents", "revisions", "withdrawals", "quarantine", "work"})
		ensure_directory(dir / area);
	refill = monotonic_ns();
	tokens = options.write_bytes_per_second;
	recover();
}
History::History(HistoryOptions options, pb::CaptureMetadata metadata)
    : impl_(std::make_unique<Impl>(std::move(options), std::move(metadata))) {}
History::~History() = default;

void History::Impl::mark_failure() {
	failed = true;
	++counters.dropped;
	std::fputs("etrace recorder: durable state uncertain, stopped writer until recovery\n", stderr);
}
void History::Impl::check_healthy() const {
	if (failed)
		throw Error("recorder requires recovery");
}
void History::Impl::check_space(uint64_t bytes) const {
	auto space = fs::space(options.state_dir);
	validation::limit(space.available >= options.free_space_floor + bytes, "recorder free space floor reached");
}
void History::Impl::replenish() {
	const auto now = monotonic_ns();
	const double rate = static_cast<double>(options.write_bytes_per_second);
	tokens = std::min(rate, tokens + rate * (now - refill) / 1e9);
	refill = now;
}
void History::Impl::charge(uint64_t bytes) {
	replenish();
	const double rate = static_cast<double>(options.write_bytes_per_second);
	// A single legal record may exceed one second's allowance. Charge its full debt.
	validation::limit(tokens >= std::min<double>(rate, bytes), "recorder write budget exceeded");
	tokens -= bytes;
}

bool History::Impl::pinned(const std::string& id) const {
	for (const auto& [_, pin] : pins)
		if (std::ranges::find(pin.segments(), id) != pin.segments().end())
			return true;
	for (const auto& [_, revision] : revisions)
		if (std::ranges::find(revision.pin.segments(), id) != revision.pin.segments().end())
			return true;
	return false;
}
int64_t History::Impl::continuous_since(int64_t now) const {
	auto first = now;
	auto expected = seq;
	for (auto it = segments.rbegin(); it != segments.rend(); ++it) {
		if (it->scope != scope || it->session != identity.session_id() || it->last_seq != expected ||
		    it->start > first)
			break;
		first = it->start;
		expected = it->first_seq - 1;
	}
	return first;
}
HistoryStats History::Impl::stats() const {
	auto result = counters;
	result.pins = pins.size();
	const auto now = monotonic_ns();
	for (const auto& segment : segments) {
		if (pinned(segment.id))
			result.pinned_bytes += segment.bytes;
	}
	result.available_before_ms =
	        std::min<uint64_t>((now - continuous_since(now)) / 1000000, options.history.count());
	return result;
}
HistoryStats History::stats() const {
	Permit permit(impl_->gate);
	return impl_->stats();
}
void History::Impl::rotate() {
	if (!active)
		return;
	auto dir = io::parent(options.state_dir / "history" / "segment");
	const auto& id = segments.back().id;
	io::publish(dir.get(), id + ".active", id + ".seg");
	active = false;
}
void History::Impl::gc(uint64_t needed) {
	auto cutoff = monotonic_ns() - duration_cast<nanoseconds>(options.history).count();
	for (auto it = segments.begin(); it != segments.end();) {
		if (active && it->id == segments.back().id)
			break;
		const bool expired = it->boot != identity.boot_id() || it->end < cutoff;
		if (!expired && counters.history_bytes + needed <= options.history_bytes && committed.size() < 262144)
			break;
		if (pinned(it->id)) {
			++it;
			continue;
		}
		io::remove(options.state_dir / "history" / (it->id + ".seg"));
		counters.history_bytes -= it->bytes;
		counters.evicted += it->keys.size();
		for (const auto& key : it->keys)
			committed.erase(key);
		it = segments.erase(it);
	}
	validation::limit(counters.history_bytes + needed <= options.history_bytes && committed.size() < 262144,
	                  "pin_budget_exhausted");
}

void History::Impl::deliver(const internal::Record& record, std::string_view encoded) {
	const auto& entry = record.entry();
	const auto bytes = encoded.size() + internal::commit_bytes;
	const auto path = options.state_dir / "history" / (entry.segment_id() + ".active");
	const auto offset = active ? segments.back().bytes : 0;
	internal::commit(path, offset, encoded);
	counters.write_bytes += bytes;
	if (!active) {
		segments.emplace_back();
		active = true;
	}
	auto& segment = segments.back();
	segment.remember(record, offset + bytes);
	seq = std::max(seq, record.ingest_seq());
	committed.emplace(internal::key(record), entry.sha256());
	counters.history_bytes += bytes;
	++counters.archived;
	extend(segment);
	observe_late(record);
}

void History::Impl::append(pb::FrameEntry entry, std::string_view bytes) {
	check_healthy();
	validation::frame(entry, bytes.size(), {});
	validation::check(entry.kind() == pb::BATCH || entry.kind() == pb::FACT_BATCH ||
	                          entry.kind() == pb::CLOCK_EVIDENCE || entry.kind() == pb::COVERAGE_LEDGER ||
	                          entry.kind() == pb::PLAN_JOURNAL || entry.kind() == pb::OPEN_WAIT_SNAPSHOT ||
	                          entry.kind() == pb::SYMBOL_TABLE,
	                  "unsupported rolling history record");
	validation::limit(bytes.size() < options.segment_bytes, "record too large for segment");
	try {
		validation::payload(entry, bytes, identity, {}, nullptr, &entry);
	} catch (const ArchiveLimit& e) {
		if (!entry.session_id().empty())
			throw InvalidArchive(e.what());
		throw;
	}
	const auto now = monotonic_ns();
	if (entry.session_id().empty())
		entry.set_session_id(identity.session_id());
	entry.set_stored_len(bytes.size());
	entry.set_raw_len(bytes.size());
	entry.set_sha256(io::digest(bytes));
	if (!entry.received_begin_ns()) {
		entry.set_received_begin_ns(unix_ns());
		entry.set_received_end_ns(entry.received_begin_ns());
	}
	entry.set_index_quality(entry.event_begin_ns() > 0 ? "event_range" : "receive_only");
	validation::limit(seq < UINT64_MAX, "ingest sequence exhausted");
	entry.set_first_seq(seq + 1);
	entry.set_last_seq(seq + 1);
	internal::Record record;
	record.set_writer(writer);
	record.set_ingest_seq(seq + 1);
	record.set_boot_id(identity.boot_id());
	record.set_run_id(identity.run_id());
	record.set_process_generation(identity.process_generation());
	record.set_scope_key(scope);
	record.set_monotonic_ns(now);
	record.set_body(bytes.data(), bytes.size());
	*record.mutable_entry() = std::move(entry);
	auto prior = committed.find(internal::key(record));
	if (prior != committed.end()) {
		if (prior->second != record.entry().sha256()) {
			++counters.conflicts;
			gaps.insert("identity_conflict");
			const auto raw = internal::encode(record);
			charge(raw.size());
			check_space(raw.size());
			const auto path = options.state_dir / "quarantine" / (random_hex(16) + ".conflict");
			io::replace(path, raw);
			counters.write_bytes += raw.size();
			++counters.quarantined;
			throw Conflict("history key reused with different content");
		}
		++counters.duplicates;
		return;
	}
	auto id = std::format("{:020}-{:020}", writer, seq + 1);
	record.mutable_entry()->set_segment_id(id);
	const auto size = record.ByteSizeLong() + 48 + internal::commit_bytes;
	validation::limit(size <= options.segment_bytes, "encoded record too large for segment");
	check_space(size * 2);
	charge(size * 2 - internal::commit_bytes);
	if (active && (segments.back().session != record.entry().session_id() ||
	               segments.back().bytes + size > options.segment_bytes ||
	               now - segments.back().start >= duration_cast<nanoseconds>(options.segment_age).count()))
		rotate();
	if (active)
		record.mutable_entry()->set_segment_id(segments.back().id);
	auto encoded = internal::encode(record);
	gc(size);
	try {
		const auto wal = options.state_dir / "wal" / "pending";
		io::replace(wal, encoded);
		counters.wal_bytes = encoded.size();
		counters.write_bytes += encoded.size();
		deliver(record, encoded);
		io::remove(wal);
		counters.wal_bytes = 0;
	} catch (...) {
		mark_failure();
		throw;
	}
}
void History::append(pb::FrameKind kind, std::string_view bytes, const std::string& id, const std::string& stream,
                     uint64_t generation) {
	pb::FrameEntry entry;
	entry.set_kind(kind);
	entry.set_batch_or_object_id(id);
	entry.set_stream_id(stream);
	entry.set_generation(generation);
	append_delivery(std::move(entry), bytes, impl_->scope);
}
void History::append_delivery(pb::FrameEntry entry, std::string_view bytes, std::string_view scope) {
	validation::check(scope == impl_->scope, "delivery outside recorder scope");
	entry.set_required(true);
	Permit permit(impl_->gate);
	try {
		impl_->append(std::move(entry), bytes);
	} catch (const ArchiveLimit&) {
		++impl_->counters.dropped;
		impl_->gaps.insert("recorder_budget_exceeded");
		throw;
	}
}

void History::check_delivery_write(uint64_t bytes) const {
	Permit permit(impl_->gate);
	impl_->check_healthy();
	impl_->check_space(bytes);
	impl_->replenish();
	validation::limit(impl_->tokens >= std::min<double>(impl_->options.write_bytes_per_second, bytes),
	                  "recorder delivery write budget exceeded");
}

void History::account_delivery_write(uint64_t bytes) {
	Permit permit(impl_->gate);
	impl_->tokens -= bytes;
	impl_->counters.write_bytes += bytes;
}

void History::mark_gap(const std::string& reason) {
	check_id(reason);
	Permit permit(impl_->gate);
	validation::limit(impl_->gaps.size() < 128 || impl_->gaps.contains(reason), "too many recorder gaps");
	impl_->gaps.insert(reason);
}
}  // namespace etrace::recorder
