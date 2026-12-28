#pragma once

#include <condition_variable>
#include <mutex>
#include <string>
#include <thread>

#include "causality/v1/diagnosis.pb.h"
#include "platform/telemetry.h"

namespace etrace::causality {
class ShadowInbox {
public:
	ShadowInbox(std::string directory, telemetry::Registry& registry);
	ShadowInbox(const ShadowInbox&) = delete;
	ShadowInbox& operator=(const ShadowInbox&) = delete;
	void offer(const v1::WindowInput& input, const v1::ImpactFilter* filter = nullptr) noexcept;

private:
	void drain(std::stop_token stop) noexcept;
	std::string directory_;
	prometheus::Counter& dropped_;
	prometheus::Counter& written_;
	std::mutex mutex_;
	std::condition_variable_any ready_;
	std::string pending_;
	bool impact_ = false;
	std::jthread writer_;
};
}  // namespace etrace::causality
