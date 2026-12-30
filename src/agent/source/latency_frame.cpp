#include "agent/source/latency_frame.h"

#include <array>
#include <cstdint>
#include <limits>
#include "platform/hex.h"

namespace etrace::agent {
namespace {
namespace v1 = causality::v1;
constexpr size_t header_size = 44, record_size = 17, max_records = 64;
constexpr std::array kinds{v1::ObservedInterval::STEP, v1::ObservedInterval::TTFT, v1::ObservedInterval::TPOT};

uint64_t little_endian(std::string_view data, size_t offset, size_t size) {
	uint64_t value = 0;
	for (size_t i = 0; i < size; ++i)
		value |= static_cast<uint64_t>(static_cast<unsigned char>(data[offset + i])) << (8 * i);
	return value;
}

void stamp(v1::ClockStamp& target, uint64_t value, uint64_t error) {
	target.set_domain("unix");
	target.set_raw_ns(value);
	target.set_normalized_ns(static_cast<int64_t>(value));
	target.set_uncertainty_ns(error);
	target.set_calibration_epoch(1);
}
}  // namespace

std::vector<v1::Event> decode_latency_frame(std::string_view bytes, std::string_view job, std::string_view host) {
	if (bytes.size() < header_size || !bytes.starts_with(latency_magic) || job.empty())
		return {};
	const auto count = little_endian(bytes, 4, 2);
	const auto jobs = little_endian(bytes, 6, 2), hosts = little_endian(bytes, 8, 2);
	const auto first = little_endian(bytes, 28, 8), error = little_endian(bytes, 36, 8);
	if (!count || count > max_records || !first || first > UINT64_MAX - (count - 1) || error >= INT64_MAX ||
	    little_endian(bytes, 10, 2) || jobs > 256 || hosts > 256 ||
	    bytes.size() != header_size + jobs + hosts + count * record_size ||
	    bytes.substr(header_size, jobs) != job || (hosts && bytes.substr(header_size + jobs, hosts) != host))
		return {};
	const auto source = hex_encode({reinterpret_cast<const uint8_t*>(bytes.data() + 12), 16});
	bytes.remove_prefix(header_size + jobs + hosts);
	std::vector<v1::Event> rows;
	rows.reserve(count);
	for (size_t i = 0; i < count; ++i, bytes.remove_prefix(record_size)) {
		const auto code = static_cast<uint8_t>(bytes[0]);
		const auto begin = little_endian(bytes, 1, 8), end = little_endian(bytes, 9, 8);
		if (code >= kinds.size() || !begin || begin >= end || end > INT64_MAX - error)
			return {};
		auto& event = rows.emplace_back();
		event.set_schema_version(1);
		event.set_provider("etrace-pytorch");
		event.set_job_id(job.data(), job.size());
		event.set_host_id(host.data(), host.size());
		event.mutable_id()->set_source_instance(source);
		event.mutable_id()->set_sequence(first + i);
		stamp(*event.mutable_stamp(), begin, error);
		event.mutable_observation()->set_kind(kinds[code]);
		stamp(*event.mutable_observation()->mutable_end(), end, error);
	}
	return rows;
}

}  // namespace etrace::agent
