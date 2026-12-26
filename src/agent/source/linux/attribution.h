#pragma once

#include <map>
#include <string>
#include <string_view>

#include "agent/source/linux/catalog.h"
#include "causality/v1/events.pb.h"

namespace etrace::agent::linux_source {

inline constexpr size_t max_entries = 16384;

void resource(causality::v1::Event& event, std::string_view kind, const std::string& label, uint64_t gen = 0);
void execution(causality::v1::Event& e, causality::v1::WorkKind kind, uint64_t end);
void wait(causality::v1::Event& e, const std::string& id, uint64_t end, causality::v1::Outcome result,
          causality::v1::Relation relation = causality::v1::RELATION_UNSPECIFIED);
std::string operation(const linux_record& r);
std::string opaque_token(std::string_view salt, uint32_t domain, uint64_t raw_addr);
void futex_call(causality::v1::Event& e, const linux_record& begin, const linux_record& end,
                std::string_view salt = {});
void socket_info(causality::v1::Event& e, const linux_record& r);
void service_interval(causality::v1::Event& e, const linux_record& begin, const linux_record& end);
void driver_ioctl_interval(causality::v1::Event& e, const linux_record& begin, const linux_record& end);
void kernel_lock_interval(causality::v1::Event& e, const linux_record& begin, const linux_record& end,
                          std::string_view salt);
void page_cache_interval(causality::v1::Event& e, const linux_record& begin, const linux_record& end,
                         std::string_view salt);
void writeback_event(causality::v1::Event& e, const linux_record& r);
void tcp_send_interval(causality::v1::Event& e, const linux_record& begin, const linux_record& end);
void epoll_interval(causality::v1::Event& e, const linux_record& begin, const linux_record& end);
void rdma_verbs_interval(causality::v1::Event& e, const linux_record& begin, const linux_record& end,
                         std::string_view salt);

class Runqueues {
public:
	bool throttle(const linux_record& begin);
	bool unthrottle(const linux_record& end, causality::v1::Event& e);
	void describe(const linux_record& begin, const linux_record& end, causality::v1::Event& e) const;

private:
	struct Interval {
		uint64_t began = 0;
		uint64_t ended = 0;
		uint64_t generation = 0;
		bool observed = false;
	};
	std::map<std::pair<uint32_t, uint64_t>, Interval> queues_;
};

}  // namespace etrace::agent::linux_source
