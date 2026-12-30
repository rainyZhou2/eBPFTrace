#pragma once

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <stop_token>
#include <string>
#include <string_view>
#include <vector>

#include "causality/v1/service.pb.h"
#include "recorder/archive.h"

namespace etrace::recorder {
std::string scope_key(const pb::CaptureMetadata&);

class Conflict : public Error {
public:
	using Error::Error;
};

struct HistoryOptions {
	std::filesystem::path state_dir;
	uint64_t segment_bytes = 8 << 20;
	uint64_t history_bytes = 512 << 20;
	uint64_t archive_bytes = 2ULL << 30;
	uint64_t wal_bytes = 32 << 20;
	uint64_t working_bytes = 512 << 20;
	uint64_t free_space_floor = 1 << 30;
	uint64_t max_pins = 2;
	uint64_t write_bytes_per_second = 2 << 20;
	std::chrono::milliseconds segment_age = std::chrono::seconds(5);
	std::chrono::milliseconds history = std::chrono::seconds(300);
	std::chrono::milliseconds archive_ttl = std::chrono::hours(72);
};

struct HistoryStats {
	uint64_t wal_bytes = 0, history_bytes = 0, pinned_bytes = 0, working_bytes = 0, archive_bytes = 0;
	uint64_t pins = 0, archived = 0, duplicates = 0, conflicts = 0, evicted = 0;
	uint64_t dropped = 0, quarantined = 0, available_before_ms = 0, write_bytes = 0;
};

struct IncidentStatus {
	std::string state;
	uint32_t revision = 0;
	std::string followup;
};

class History {
public:
	using Enrich = std::function<void(ArchiveWriter&, const std::vector<causality::v1::FactBatch>&, bool)>;
	History(HistoryOptions, pb::CaptureMetadata);
	~History();
	History(const History&) = delete;
	History& operator=(const History&) = delete;

	void append(pb::FrameKind kind, std::string_view bytes, const std::string& id,
	            const std::string& stream = "local", uint64_t generation = 1);
	void append_delivery(pb::FrameEntry entry, std::string_view bytes, std::string_view scope);
	void check_delivery_write(uint64_t bytes) const;
	void account_delivery_write(uint64_t bytes);
	void mark_gap(const std::string& reason);
	void pin(std::string incident_id, std::string request_id, std::chrono::milliseconds before,
	         std::chrono::milliseconds after, std::string target = {});
	std::filesystem::path publish(const std::string& incident_id, std::vector<std::string> gaps = {},
	                              Enrich enrich = {}, std::stop_token stop = {});
	std::vector<std::string> ready() const;
	void cancel(const std::string& incident_id);
	std::string cancel_capture(const std::string& incident_id);
	std::string status(const std::string& incident_id) const;
	IncidentStatus incident_status(const std::string& incident_id) const;
	HistoryStats stats() const;

private:
	struct Impl;
	std::unique_ptr<Impl> impl_;
};
}  // namespace etrace::recorder
