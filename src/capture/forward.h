#pragma once

#include <future>
#include <memory>
#include <optional>

#include "agent/delivery/mirror.h"
#include "agent/fact_options.h"
#include "agent/plugin.h"
#include "recorder/history.h"

namespace etrace::capture {

struct ForwardOptions {
	bool enabled = false;
	std::string tenant;
	uint64_t queue_bytes = 32 << 20;
	Duration archive_interval = 60s;
	recorder::HistoryOptions history{.segment_bytes = 16 << 20};
	void validate() const;
};
void decode_fields(config::Fields& fields, ForwardOptions& options);

struct ForwardStats {
	uint64_t queued_bytes, accepted, archived, published, lost, failures;
	uint64_t durable, recovered, pending_bytes, quarantined, persistence_failures;
};

enum class ForwardReceipt { durable, partial, failed, stopped };

class ForwardArchive final : public agent::delivery::Mirror {
public:
	ForwardArchive(const ForwardOptions& options, const agent::FactOptions& facts, const std::string& host,
	               const std::string& version, bool profile, agent::Deps deps);
	~ForwardArchive() override;
	ForwardArchive(const ForwardArchive&) = delete;
	ForwardArchive& operator=(const ForwardArchive&) = delete;

	void offer(agent::delivery::Payload kind, std::string_view id, std::string_view bytes) noexcept override;
	// An empty result means admission failed. The future only covers the local queue.
	std::optional<std::future<ForwardReceipt>> submit(agent::delivery::Payload kind, std::string_view id,
	                                                  std::string_view bytes);
	ForwardStats stats() const;
	void close();

private:
	struct Impl;
	std::unique_ptr<Impl> impl_;
};
}  // namespace etrace::capture
