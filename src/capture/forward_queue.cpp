#include "capture/forward_queue.h"

#include <fcntl.h>

#include <algorithm>

#include "platform/digest.h"
#include "platform/hex.h"
#include "recorder/io.h"
#include "recorder/segment.h"
#include "recorder/validate.h"

namespace etrace::capture {
namespace {
namespace fs = std::filesystem;
namespace pb = recorder::pb;
namespace io = recorder::io;
using recorder::internal::Record;
using namespace std::chrono;
constexpr std::array kinds{pb::PLAN_JOURNAL, pb::FACT_BATCH, pb::BATCH};
constexpr std::array streams{"outcomes", "facts", "profile"};
constexpr std::array<size_t, 7> schedule{0, 1, 0, 2, 0, 1, 0};

int64_t timestamp() {
	return duration_cast<nanoseconds>(steady_clock::now().time_since_epoch()).count();
}

size_t lane(pb::FrameKind kind) {
	auto found = std::ranges::find(kinds, kind);
	if (found == kinds.end())
		throw recorder::InvalidArchive("invalid mirror record kind");
	return found - kinds.begin();
}
}  // namespace

size_t LiveSchedule::next() {
	const auto lane = schedule[cursor_];
	cursor_ = (cursor_ + 1) % schedule.size();
	return lane;
}

bool LiveSchedule::admits(size_t lane, uint64_t used, uint64_t cost, uint64_t capacity, size_t slots) {
	if (lane >= kinds.size())
		return false;
	const auto reserve = lane == 0 ? 0 : lane == 1 ? capacity / 16 : capacity / 4;
	const size_t limit = lane == 0 ? 4096 : lane == 1 ? 3840 : 3072;
	return slots < limit && cost <= capacity - reserve && used <= capacity - reserve - cost;
}

ForwardQueue::ForwardQueue(const recorder::HistoryOptions& options, const pb::CaptureMetadata& meta)
    : session_(meta.session_id()),
      scope_(recorder::scope_key(meta)),
      capacity_(options.wal_bytes - options.segment_bytes),
      history_(options.history) {
	if (options.wal_bytes <= options.segment_bytes || capacity_ > (1ULL << 40))
		throw Error("invalid mirror WAL capacity");
	uint64_t held = 0;
	size_t count = 0;
	for (const auto* stream : streams) {
		const auto path = options.state_dir / ("mirror-" + std::string(stream));
		if (!fs::exists(path))
			continue;
		recorder::validation::check(fs::is_directory(fs::symlink_status(path)),
		                            "invalid local queue directory");
		for (const auto& file : fs::directory_iterator(path)) {
			recorder::validation::check(fs::is_regular_file(file.symlink_status()),
			                            "invalid local queue file");
			if (file.path().extension() != ".rec")
				continue;
			const auto size = file.file_size();
			recorder::validation::limit(++count <= 4096 && size <= capacity_ - held,
			                            "retained local queues exceed configured WAL budget");
			held += size;
		}
	}
	for (size_t i = 0; i < streams.size(); ++i) {
		const auto path = options.state_dir / ("mirror-" + std::string(streams[i]));
		lanes_[i] = std::make_unique<spool::Spool>(path.string(), capacity_);
		if (lanes_[i]->size())
			oldest_[i] = timestamp();
	}
	io::sync_dir(options.state_dir);
}

uint64_t ForwardQueue::bytes() const {
	uint64_t result = 0;
	for (const auto& queue : lanes_)
		result += queue->bytes();
	return result;
}
uint64_t ForwardQueue::pending() const {
	uint64_t result = 0;
	for (const auto& queue : lanes_)
		result += queue->size();
	return result;
}
uint64_t ForwardQueue::quarantined() const {
	uint64_t result = 0;
	for (const auto& queue : lanes_)
		result += queue->corrupted() + queue->evicted();
	return result;
}
uint64_t ForwardQueue::oldest_age_ms() const {
	auto now = timestamp(), oldest = now;
	for (const auto time : oldest_)
		if (time)
			oldest = std::min(oldest, time);
	return (now - oldest) / 1000000;
}

uint64_t ForwardQueue::stage(recorder::History& history, Kind kind, const std::string& id, std::string_view payload) {
	const auto i = lane(kind);
	Record record;
	record.set_scope_key(scope_);
	record.set_monotonic_ns(timestamp());
	record.set_body(payload.data(), payload.size());
	auto& entry = *record.mutable_entry();
	entry.set_session_id(session_);
	entry.set_kind(kind);
	entry.set_batch_or_object_id(id);
	entry.set_stream_id(streams[i]);
	entry.set_generation(1);
	entry.set_received_begin_ns(duration_cast<nanoseconds>(system_clock::now().time_since_epoch()).count());
	entry.set_received_end_ns(entry.received_begin_ns());
	recorder::validation::frame(entry, payload.size(), {});
	const auto encoded = record.SerializeAsString();
	recorder::validation::limit(LiveSchedule::admits(i, bytes(), encoded.size(), capacity_, pending()),
	                            "local delivery queue exhausted");
	history.check_delivery_write(encoded.size());
	lanes_[i]->put(encoded);
	if (!oldest_[i])
		oldest_[i] = record.monotonic_ns();
	return encoded.size();
}

bool ForwardQueue::deliver(recorder::History& history, milliseconds before) {
	for (size_t remaining = schedule.size(); remaining; --remaining) {
		const auto i = order_.next();
		auto& queue = *lanes_[i];
		auto saved = queue.peek();
		if (!saved) {
			oldest_[i] = 0;
			continue;
		}
		bool validated = false;
		try {
			Record record;
			recorder::validation::parse(record, saved->data);
			const auto& entry = record.entry();
			const auto& id = entry.batch_or_object_id();
			recorder::validation::check(
			        record.scope_key() == scope_ && is_lower_hex(entry.session_id(), 32) &&
			                entry.kind() == kinds[i] && entry.stream_id() == streams[i] &&
			                entry.generation() == 1 && record.monotonic_ns() > 0 &&
			                record.monotonic_ns() <= timestamp(),
			        "mirror delivery scope mismatch");
			oldest_[i] = record.monotonic_ns();
			bool trigger = false;
			if (entry.kind() == pb::FACT_BATCH) {
				causality::v1::FactBatch batch;
				recorder::validation::parse(batch, record.body());
				trigger = batch.has_trigger();
			}
			validated = true;
			history.append_delivery(entry, record.body(), record.scope_key());
			if (trigger) {
				const auto incident = sha256_hex(entry.session_id() + "/" + id);
				const auto age = ceil<milliseconds>(nanoseconds(timestamp() - record.monotonic_ns()));
				if (session_ != entry.session_id())
					history.mark_gap("mirror_trigger_replayed");
				history.pin(incident, incident, std::min(history_, age + before), 0ms);
			}
		} catch (const recorder::InvalidArchive&) {
			queue.quarantine(saved->id);
			throw;
		} catch (const recorder::Conflict&) {
			queue.quarantine(saved->id);
			throw;
		} catch (const recorder::ArchiveLimit&) {
			if (!validated)
				queue.quarantine(saved->id);
			throw;
		}
		queue.ack(saved->id);
		if (!queue.size())
			oldest_[i] = 0;
		return true;
	}
	return false;
}

ForwardPeriod::ForwardPeriod(const recorder::HistoryOptions& opts, const pb::CaptureMetadata& meta,
                             recorder::History& history)
    : path_(opts.state_dir / ".forward-active"),
      scope_(recorder::scope_key(meta)),
      id_(random_hex(16)),
      history_(opts.history),
      begin_ns_(timestamp()) {
	auto stale = path_;
	stale += ".tmp";
	if (fs::exists(stale)) {
		io::remove(stale);
		interrupted_ = true;
	}
	if (fs::exists(path_)) {
		interrupted_ = true;
		auto file = io::open(path_, O_RDONLY);
		if (file.size() != 32 || !is_lower_hex(file.read(0, 32), 32)) {
			Record prior;
			recorder::internal::load(path_, prior, 4096);
			const auto& id = prior.entry().batch_or_object_id();
			recorder::validation::check(
			        is_lower_hex(id, 32) && is_lower_hex(prior.scope_key(), 64) && prior.monotonic_ns() > 0,
			        "invalid mirror checkpoint");
			if (prior.scope_key() == scope_ && history.status(id) == "unknown") {
				recorder::validation::check(prior.monotonic_ns() <= begin_ns_,
				                            "mirror clock moved backwards");
				begin_ns_ = prior.monotonic_ns();
				id_ = id;
				pending_ = true;
			}
		}
	}
	save();
}

void ForwardPeriod::save() {
	Record marker;
	marker.set_scope_key(scope_);
	marker.set_monotonic_ns(begin_ns_);
	marker.mutable_entry()->set_batch_or_object_id(id_);
	io::replace(path_, recorder::internal::encode(marker));
}

void ForwardPeriod::seal(recorder::History& history) {
	if (!pending_)
		return;
	const auto end = timestamp();
	const auto before = std::min(history_, ceil<milliseconds>(nanoseconds(end - begin_ns_)) + 1ms);
	history.pin(id_, id_, before, 0ms);
	begin_ns_ = end;
	id_ = random_hex(16);
	save();
	pending_ = false;
}

void ForwardPeriod::close() {
	if (!pending_)
		io::remove(path_);
}
}  // namespace etrace::capture
