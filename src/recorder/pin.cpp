#include "recorder/history_internal.h"

#include <algorithm>
#include <thread>

#include "platform/hex.h"
#include "recorder/coverage.h"
#include "recorder/followup.h"
#include "recorder/validate.h"

namespace etrace::recorder {
using namespace std::chrono;
std::string_view observed_source(const causality::v1::Event& event) {
	if (event.has_capabilities() || event.has_gap() || event.has_coverage_manifest() ||
	    event.activity().has_coverage_heartbeat() || event.payload_case() == causality::v1::Event::PAYLOAD_NOT_SET)
		return {};
	const auto& provider = event.provider();
	if (provider == "etrace.offcpu")
		return "offcpu";
	if (provider == "etrace-linux")
		return "etrace-linux";
	if (provider == "etrace-cupti" || provider == "etrace-nccl" || provider == "etrace-rdma" ||
	    provider == "etrace-pytorch" || provider == "etrace-pytorch-fr" || provider == "etrace-workload")
		return "sdk";
	return {};
}
namespace {
constexpr unsigned publication_attempts = 3;

void add_gap(pb::CaptureMetadata& meta, const std::string& reason) {
	if (std::ranges::find(meta.gaps(), reason) == meta.gaps().end())
		meta.add_gaps(reason);
}
bool contains(const internal::Pin& pin, const std::string& id) {
	return std::ranges::find(pin.segments(), id) != pin.segments().end();
}

class Snapshot {
public:
	Snapshot(ArchiveWriter& out, const internal::Pin& pin, bool gather)
	    : out_(out), pin_(pin), scope_(scope_key(pin.metadata())), gather_(gather), followup_(pin.metadata()) {}

	void inherit(const ArchiveReader& parent) {
		const auto& meta = pin_.metadata();
		validation::check(scope_key(parent.metadata()) == scope_ &&
		                          parent.metadata().incident_id() == meta.incident_id() &&
		                          parent.metadata().request_id() == meta.request_id() &&
		                          parent.metadata().revision() + 1 == meta.revision() &&
		                          !meta.parent_digests().empty() &&
		                          parent.id() == meta.parent_digests(meta.parent_digests_size() - 1),
		                  "late revision parent changed");
		for (const auto& frame : parent.index().frames()) {
			if (frame.segment_id().empty())
				continue;
			append_frame(frame, parent.read(frame.ordinal()));
			inherited_through_ = std::max(inherited_through_, frame.last_seq());
		}
	}

	void append(const internal::Record& record) {
		if (record.ingest_seq() <= inherited_through_ ||
		    (record.monotonic_ns() > pin_.end_ns() && !overlaps_cutoff(pin_, record)))
			return;
		const auto& meta = pin_.metadata();
		if (record.monotonic_ns() < pin_.begin_ns()) {
			if (meta.target().empty() || record.entry().kind() != pb::FACT_BATCH)
				return;
			causality::v1::FactBatch batch;
			validation::parse(batch, record.body());
			if (!followup_.is_parent(batch))
				return;
		}
		validation::check(scope_ == record.scope_key() && meta.run_id() == record.run_id() &&
		                          meta.boot_id() == record.boot_id() &&
		                          meta.process_generation() == record.process_generation(),
		                  "snapshot scope mismatch");
		append_frame(record.entry(), record.body());
	}

	void append_frame(const pb::FrameEntry& entry, std::string_view body) {
		out_.append(entry, body);
		auto& stream = streams_[{entry.session_id(), entry.stream_id(), entry.generation()}];
		if (!stream.first_seq()) {
			stream.set_stream_id(entry.stream_id());
			stream.set_session_id(entry.session_id());
			stream.set_generation(entry.generation());
			stream.set_first_seq(entry.first_seq());
		}
		stream.set_last_seq(entry.last_seq());
		stream.set_cutoff_ns(entry.received_end_ns());
		stream.set_termination("snapshot_cutoff");
		++count_;
		if (entry.kind() == pb::BATCH || entry.kind() == pb::OPEN_WAIT_SNAPSHOT)
			observed_.insert("offcpu");
		if (entry.kind() == pb::PLAN_JOURNAL)
			followup_.receipt(body);
		if (entry.kind() == pb::FACT_BATCH) {
			causality::v1::FactBatch batch;
			validation::parse(batch, body);
			followup_.observe(batch);
			for (const auto& event : batch.events())
				if (auto source = observed_source(event); !source.empty())
					observed_.insert(source);
			if (!gather_ || parent_sealed_)
				return;
			const bool targeted = !pin_.metadata().target().empty();
			if (!targeted && truncated_)
				return;
			parent_sealed_ = followup_.is_parent(batch);
			const size_t max_bytes = targeted ? 8 << 20 : 16 << 20;
			const auto size = batch.ByteSizeLong();
			if (size > max_bytes || batch.events_size() > 50000) {
				truncated_ = true;
				return;
			}
			while (size > max_bytes - bytes_ || batch.events_size() > 50000 - events_) {
				truncated_ = true;
				if (!targeted)
					return;
				bytes_ -= facts_.front().ByteSizeLong();
				events_ -= facts_.front().events_size();
				facts_.pop_front();
			}
			events_ += batch.events_size();
			bytes_ += size;
			facts_.push_back(std::move(batch));
		}
	}

	void finish(const History::Enrich& enrich, uint64_t evicted) {
		if (truncated_)
			add_gap(out_.metadata(), "fact_gather_truncated");
		if (streams_.empty())
			add_gap(out_.metadata(), "empty_snapshot");
		for (const auto& name : out_.metadata().expected_sources()) {
			if (!observed_.contains(name) && std::ranges::find(out_.metadata().missing_sources(), name) ==
			                                         out_.metadata().missing_sources().end()) {
				out_.metadata().add_missing_sources(name);
				add_gap(out_.metadata(), "missing_source");
			}
		}
		if (enrich) {
			std::vector<causality::v1::FactBatch> batches(std::make_move_iterator(facts_.begin()),
			                                              std::make_move_iterator(facts_.end()));
			enrich(out_, batches, truncated_);
		}
		followup_.write(out_);
		pb::CoverageLedger ledger;
		ledger.set_persisted(count_);
		ledger.set_archived(count_);
		ledger.set_evicted(evicted);
		ledger.set_interrupted(out_.metadata().interrupted());
		*ledger.mutable_gaps() = out_.metadata().gaps();
		for (auto& [_, stream] : streams_) {
			if (std::ranges::find(ledger.gaps(), stream.stream_id() + "_barrier_timeout") !=
			    ledger.gaps().end())
				stream.set_termination("barrier_timeout");
			else
				stream.set_persisted_through(stream.last_seq());
			*ledger.add_streams() = std::move(stream);
		}
		out_.append(pb::COVERAGE_LEDGER, ledger.SerializeAsString(), "snapshot", "ledger");
	}

private:
	ArchiveWriter& out_;
	const internal::Pin& pin_;
	const std::string scope_;
	bool gather_, truncated_ = false, parent_sealed_ = false;
	internal::Followup followup_;
	std::set<std::string_view> observed_;
	size_t bytes_ = 0;
	int events_ = 0;
	uint64_t count_ = 0, inherited_through_ = 0;
	std::map<std::tuple<std::string, std::string, uint64_t>, pb::StreamCoverage> streams_;
	std::deque<causality::v1::FactBatch> facts_;
};
}  // namespace

fs::path History::Impl::archive(const std::string& id) const {
	return options.state_dir / "incidents" / (id + ".r1.etrace");
}
void History::Impl::persist(const internal::Pin& pin) {
	const auto raw = internal::encode(pin);
	validation::limit(raw.size() <= (8 << 20), "pin too large");
	io::replace(options.state_dir / "pins" / (pin.metadata().incident_id() + ".pin"), raw);
	counters.write_bytes += raw.size();
	tokens -= raw.size();
}
void History::Impl::extend(const internal::Segment& segment) {
	for (auto& [_, pin] : pins) {
		if (!pin.sealed() && segment.start <= pin.end_ns() && segment.end >= pin.begin_ns() &&
		    !contains(pin, segment.id) && segment.scope == scope_key(pin.metadata())) {
			pin.add_segments(segment.id);
			persist(pin);
		}
	}
}
void History::Impl::pin(internal::Pin pin) {
	check_healthy();
	auto& meta = *pin.mutable_metadata();
	const auto id = meta.incident_id();
	const auto& request = meta.request_id();
	if (auto prior = withdrawals.find(id); prior != withdrawals.end()) {
		if (!prior->second.same_scope || prior->second.request_id != request)
			throw Conflict("withdrawn incident ID conflict");
		return;
	}
	auto existing = pins.find(id);
	auto final = published.find(id);
	if (existing != pins.end() || final != published.end()) {
		const auto& previous =
		        existing != pins.end() ? existing->second.metadata().request_id() : final->second.request_id;
		if (request != previous || (existing != pins.end() && !same_scope(existing->second.metadata())) ||
		    (final != published.end() && !final->second.same_scope))
			throw Conflict("incident ID already bound to another request");
		return;
	}
	expire();
	validation::limit(pins.size() < options.max_pins, "pin_budget_exhausted");
	uint64_t bytes = 0, held = 0;
	const int64_t first = continuous_since(meta.trigger_monotonic_ns());
	// A zero lookback still includes the committed trigger. Only that batch is read from before the window.
	const auto trigger = meta.target().empty()
	                             ? segments.rend()
	                             : std::find_if(segments.rbegin(), segments.rend(), [&](const auto& segment) {
		                               return segment.scope == scope && segment.session == meta.session_id() &&
		                                      std::ranges::any_of(segment.keys, [](const auto& key) {
			                                      return std::get<2>(key) == "facts";
		                                      });
	                               });
	for (const auto& seg : segments) {
		const bool chosen = seg.scope == scope && seg.start <= pin.end_ns() &&
		                    (seg.end >= pin.begin_ns() || (trigger != segments.rend() && &seg == &*trigger));
		if (chosen) {
			if (seg.session != meta.session_id())
				add_gap(meta, "session_boundary");
			pin.add_segments(seg.id);
			bytes += seg.bytes;
		}
		if (chosen || pinned(seg.id))
			held += seg.bytes;
	}
	const auto post = pin.end_ns() - meta.trigger_monotonic_ns();
	const uint64_t reserve = post > 0 ? std::max<uint64_t>(options.segment_bytes,
	                                                       options.write_bytes_per_second *
	                                                               static_cast<uint64_t>(post / 1000000) / 1000)
	                                  : 0;
	validation::limit(held + reserve <= options.history_bytes && bytes + reserve <= options.working_bytes &&
	                          counters.archive_bytes + bytes + reserve <= options.archive_bytes,
	                  "pin_budget_exhausted");
	check_space(bytes + reserve);
	meta.set_available_before_ms((meta.trigger_monotonic_ns() - std::max(first, pin.begin_ns())) / 1000000);
	if (first > pin.begin_ns())
		add_gap(meta, "history_clipped");
	for (const auto& reason : gaps)
		add_gap(meta, reason);
	rotate();
	try {
		persist(pin);
		pins.emplace(id, std::move(pin));
	} catch (...) {
		mark_failure();
		throw;
	}
}
void History::pin(std::string id, std::string request, milliseconds before, milliseconds after, std::string target) {
	check_id(id);
	check_id(request);
	if (before < 0ms || before > impl_->options.history || after < 0ms || after > 24h)
		throw Error("invalid snapshot interval");
	Permit permit(impl_->gate);
	internal::Pin pin;
	const auto now = monotonic_ns();
	pin.set_begin_ns(now - duration_cast<nanoseconds>(before).count());
	pin.set_end_ns(now + duration_cast<nanoseconds>(after).count());
	auto& meta = *pin.mutable_metadata();
	meta = impl_->identity;
	meta.set_incident_id(id);
	meta.set_request_id(request);
	if (!target.empty()) {
		validation::limit(target.size() <= 4096, "snapshot target too large");
		meta.set_target(std::move(target));
	}
	meta.set_trigger_unix_ns(unix_ns());
	meta.set_trigger_monotonic_ns(now);
	meta.set_revision(1);
	meta.set_archive_uuid(random_hex(16));
	impl_->pin(std::move(pin));
}
std::vector<std::string> History::ready() const {
	Permit permit(impl_->gate);
	std::vector<std::string> ids;
	if (impl_->failed)
		return ids;
	for (const auto& [id, pin] : impl_->pins)
		if (!impl_->withdrawals.contains(id) && (pin.sealed() || monotonic_ns() >= pin.end_ns()) &&
		    id != impl_->publishing &&
		    (!impl_->failures.contains(id) || impl_->failures.at(id) < publication_attempts))
			ids.push_back(id);
	for (const auto& [id, _] : impl_->revisions)
		if (impl_->revision_ready(id) &&
		    (!impl_->failures.contains(id) || impl_->failures.at(id) < publication_attempts))
			ids.push_back(id);
	return ids;
}
bool History::Impl::same_scope(const pb::CaptureMetadata& m) const {
	return scope_key(m) == scope;
}
std::string History::status(const std::string& id) const {
	return incident_status(id).state;
}
IncidentStatus History::incident_status(const std::string& id) const {
	Permit permit(impl_->gate);
	if (auto final = impl_->published.find(id); final != impl_->published.end()) {
		if (!final->second.same_scope)
			return {"unknown"};
		return {"published", final->second.revision, final->second.followup};
	}
	if (auto prior = impl_->withdrawals.find(id); prior != impl_->withdrawals.end()) {
		if (!prior->second.same_scope)
			return {"unknown"};
		return {id == impl_->publishing ? "cancel_requested" : "cancelled"};
	}
	const auto pin = impl_->pins.find(id);
	if (pin == impl_->pins.end() || !impl_->same_scope(pin->second.metadata()))
		return {"unknown"};
	if (impl_->publishing == id)
		return {"publishing"};
	if (impl_->failed || (impl_->failures.contains(id) && impl_->failures.at(id) >= publication_attempts))
		return {"failed"};
	return {"pending"};
}
void History::Impl::release(const std::string& id) {
	const auto path = options.state_dir / "pins" / (id + ".pin");
	if (fs::exists(path))
		io::remove(path);
	else
		io::sync_dir(path.parent_path());
	pins.erase(id);
	if (!published.contains(id))
		revisions.erase(id);
	failures.erase(id);
}
std::string History::cancel_capture(const std::string& id) {
	check_id(id);
	Permit permit(impl_->gate);
	if (auto done = impl_->published.find(id); done != impl_->published.end())
		return done->second.same_scope ? "published" : "unknown";
	if (auto prior = impl_->withdrawals.find(id); prior != impl_->withdrawals.end()) {
		if (!prior->second.same_scope)
			return "unknown";
		return id == impl_->publishing ? "cancel_requested" : "cancelled";
	}
	auto pin = impl_->pins.find(id);
	if (pin == impl_->pins.end() || !impl_->same_scope(pin->second.metadata()))
		return "unknown";
	impl_->expire();
	validation::limit(impl_->withdrawals.size() < Impl::max_withdrawals, "cancellation receipt budget exhausted");
	internal::Pin record;
	*record.mutable_metadata() = pin->second.metadata();
	record.set_sealed(true);
	const auto raw = internal::encode(record);
	validation::limit(raw.size() <= 65536, "cancellation receipt too large");
	const auto path = impl_->options.state_dir / "withdrawals" / (id + ".cancel");
	io::replace(path, raw);
	impl_->counters.write_bytes += raw.size();
	impl_->tokens -= raw.size();
	impl_->withdrawals.emplace(id, Impl::Publication{record.metadata().request_id(), true});
	if (impl_->publishing == id) {
		impl_->cancelled = true;
		return "cancel_requested";
	}
	impl_->release(id);
	return "cancelled";
}

void History::cancel(const std::string& id) {
	check_id(id);
	Permit permit(impl_->gate);
	auto pin = impl_->pins.find(id);
	if (pin == impl_->pins.end() || !impl_->same_scope(pin->second.metadata()))
		return;
	if (impl_->publishing == id) {
		impl_->cancelled = true;
		return;
	}
	impl_->release(id);
}

void History::Impl::throttle(uint64_t bytes, std::stop_token stop, steady_clock::time_point deadline) {
	for (;;) {
		{
			Permit permit(gate);
			if (cancelled || stop.stop_requested())
				throw Error("snapshot publication cancelled");
			validation::limit(steady_clock::now() < deadline, "snapshot write deadline exceeded");
			if (!bytes)
				return;
			replenish();
			const auto rate = options.write_bytes_per_second;
			const uint64_t reserve = std::min<uint64_t>(rate / 4, 128 << 10);
			if (tokens >= std::min(rate, bytes + reserve)) {
				check_space(bytes);
				tokens -= bytes;
				counters.write_bytes += bytes;
				counters.working_bytes += bytes;
				return;
			}
		}
		std::this_thread::sleep_for(20ms);
	}
}

fs::path History::Impl::publish(const std::string& id, std::vector<std::string> reasons, const Enrich& enrich,
                                std::stop_token stop) {
	auto path = archive(id);
	fs::path parent;
	uint64_t through = 0;
	internal::Pin snapshot;
	ReaderLimits limits;
	uint64_t evicted;
	{
		Permit permit(gate);
		check_healthy();
		const bool revising = revision_ready(id);
		if (!revising && published.contains(id) && !pins.contains(id))
			return path;
		if (!publishing.empty())
			throw ArchiveLimit("snapshot publisher busy");
		auto it = pins.find(id);
		if ((!revising && it == pins.end()) || withdrawals.contains(id))
			throw Error("unknown or cancelled incident");
		auto& pin = revising ? revisions.at(id).pin : it->second;
		const auto now = monotonic_ns();
		if (!pin.sealed() && now < pin.end_ns() && reasons.empty())
			throw Error("snapshot post-window remains open");
		if (stop.stop_requested())
			throw Error("snapshot publication cancelled");
		auto& attempts = failures[id];
		validation::limit(attempts < publication_attempts, "publication exhausted retry budget");
		if (!revising && published.contains(id)) {
			++attempts;
			release(id);
			return path;
		}
		try {
			auto& meta = *pin.mutable_metadata();
			if (!pin.sealed()) {
				if (now < pin.end_ns()) {
					pin.set_end_ns(now);
					meta.set_interrupted(true);
					add_gap(meta, "post_window_interrupted");
				}
				meta.set_actual_after_ms((pin.end_ns() - meta.trigger_monotonic_ns()) / 1000000);
				rotate();
				if (!revising) {
					for (auto seg = segments.rbegin();
					     seg != segments.rend() && seg->end > pin.end_ns(); ++seg)
						if (seg->scope == scope_key(meta) && !contains(pin, seg->id))
							pin.add_segments(seg->id);
					std::ranges::sort(*pin.mutable_segments());
				}
				pin.set_sealed(true);
			}
			for (const auto& gap : reasons)
				add_gap(meta, gap);
			for (const auto& gap : gaps)
				add_gap(meta, gap);
			if (!revising)
				persist(pin);
			snapshot = pin;
			through = seq;
			if (revising) {
				rotate();
				auto& next = *snapshot.mutable_metadata();
				const auto& previous = published.at(id);
				parent = revision_path(id, previous.revision);
				path = revision_path(id, previous.revision + 1);
				next.set_revision(previous.revision + 1);
				next.add_parent_digests(previous.digest);
				next.set_archive_uuid(internal::revision_uuid(previous.digest));
				next.clear_missing_sources();
				next.clear_reason();
				auto& reasons = *next.mutable_gaps();
				auto end = std::remove_if(reasons.begin(), reasons.end(), [](const auto& value) {
					return value == "missing_source" || value == "empty_snapshot" ||
					       value == "trigger_target_missing";
				});
				reasons.erase(end, reasons.end());
			} else if (!revisions.contains(id)) {
				watch(pin, through);
			}
			evicted = counters.evicted;
			limits.archive_bytes = std::min(
			        {limits.archive_bytes, options.working_bytes,
			         options.archive_bytes - std::min(options.archive_bytes, counters.archive_bytes)});
			cancelled = false;
			publishing = id;
		} catch (...) {
			++attempts;
			throw;
		}
	}
	try {
		if (!fs::exists(path)) {
			const auto allowance = seconds(std::clamp<uint64_t>(
			        3 * limits.archive_bytes / options.write_bytes_per_second, 5, 3600));
			const auto deadline = steady_clock::now() + allowance;
			ArchiveWriter out(path, snapshot.metadata(), limits,
			                  [&](uint64_t bytes) { throttle(bytes, stop, deadline); });
			Snapshot collector(out, snapshot, static_cast<bool>(enrich));
			if (!parent.empty())
				collector.inherit(ArchiveReader(parent, [&] {
					if (stop.stop_requested() || steady_clock::now() >= deadline)
						throw ArchiveLimit("parent read interrupted");
				}));
			for (const auto& segment : snapshot.segments()) {
				const auto file = options.state_dir / "history" / (segment + ".seg");
				if (!fs::exists(file)) {
					add_gap(out.metadata(), "missing_segment");
					continue;
				}
				internal::scan(file, options.segment_bytes, false,
				               [&](const internal::Record& r, uint64_t) { collector.append(r); });
			}
			collector.finish(enrich, evicted);
			out.finish();
		}
		ArchiveReader reader(path);
		validation::check(reader.metadata().archive_uuid() == snapshot.metadata().archive_uuid(),
		                  "published archive ID conflict");
		const auto followup = reader.followup();
		Permit permit(gate);
		const auto size = fs::file_size(path);
		const auto& metadata = reader.metadata();
		published.insert_or_assign(
		        id, Publication{metadata.request_id(), same_scope(metadata),
		                        static_cast<uint32_t>(metadata.revision()), reader.id(), followup});
		if (!parent.empty()) {
			auto& revision = revisions.at(id);
			auto& remaining = *revision.pin.mutable_segments();
			remaining.erase(remaining.begin(), remaining.begin() + snapshot.segments_size());
			revision.through = through;
			*revision.pin.mutable_metadata() = metadata;
			revision.pin.mutable_metadata()->clear_segment_ids();
			revision.pin.mutable_metadata()->clear_window_ids();
			if (metadata.revision() >= 32)
				revisions.erase(id);
		}
		counters.archive_bytes += size;
		counters.working_bytes = 0;
		if (parent.empty())
			release(id);
		else
			failures.erase(id);
		publishing.clear();
	} catch (...) {
		Permit permit(gate);
		publishing.clear();
		counters.working_bytes = 0;
		if (!stop.stop_requested() || published.contains(id)) {
			if (++failures[id] >= publication_attempts && !parent.empty()) {
				revisions.erase(id);
				gaps.insert("late_revision_failed");
			}
		}
		if (cancelled && !fs::exists(path))
			release(id);
		throw;
	}
	return path;
}
fs::path History::publish(const std::string& id, std::vector<std::string> gaps, Enrich enrich, std::stop_token stop) {
	check_id(id);
	return impl_->publish(id, std::move(gaps), enrich, stop);
}
}  // namespace etrace::recorder
