#include "agent/source/time_sync.h"
#include <fcntl.h>
#include <sys/stat.h>
#include <sys/timex.h>
#include <unistd.h>
#include <array>
#include <nlohmann/json.hpp>
#include "platform/json_record.h"

namespace etrace::agent {
TimeSync parse_sync(std::string_view payload, int64_t now_ns) {
	const TimeSync invalid{"file"};
	if (payload.size() > 4096 || payload.empty())
		return invalid;
	auto data = parse_flat_record(payload);
	if (!data.is_object() || data.size() != 4 || !data.contains("source") || !data.contains("observed_ns") ||
	    !data.contains("offset_ns") || !data.contains("uncertainty_ns"))
		return invalid;
	auto& source = data["source"];
	auto& offset = data["offset_ns"];
	if ((source != "chrony" && source != "ptp") || !offset.is_number_integer() || offset > 60000000000LL ||
	    offset < -60000000000LL || (offset.is_number_unsigned() && offset.get<uint64_t>() > 60000000000ULL) ||
	    !data["observed_ns"].is_number_unsigned() || !data["uncertainty_ns"].is_number_unsigned())
		return invalid;
	const auto observed = data["observed_ns"].get<uint64_t>();
	const auto error = data["uncertainty_ns"].get<uint64_t>();
	if (now_ns <= 0 || !observed || observed > static_cast<uint64_t>(now_ns) ||
	    static_cast<uint64_t>(now_ns) - observed > 30000000000ULL || error > 60000000000ULL || !error)
		return invalid;
	return {source.get<std::string>(), true, offset.get<int64_t>(), error};
}
TimeSync read_sync(const std::string& mode, const std::string& path, int64_t now_ns) {
	if (mode == "kernel") {
		timex tx{};
		int status = ::adjtimex(&tx);
		if (status < 0 || status == TIME_ERROR || (tx.status & STA_UNSYNC) || tx.maxerror < 0 ||
		    tx.maxerror > 60000000)
			return {"kernel"};
		return {"kernel", true, 0, static_cast<uint64_t>(tx.maxerror) * 1000};
	}
	if (mode != "file")
		return {"configured"};
	struct File {
		int fd;
		~File() {
			if (fd >= 0)
				::close(fd);
		}
	} file{::open(path.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK)};
	struct stat info{};
	if (file.fd < 0 || ::fstat(file.fd, &info) || !S_ISREG(info.st_mode) ||
	    (info.st_uid != 0 && info.st_uid != ::geteuid()) || (info.st_mode & 0022) || info.st_size <= 0 ||
	    info.st_size > 4096)
		return {"file"};
	std::array<char, 4097> bytes;
	auto n = ::read(file.fd, bytes.data(), bytes.size());
	if (n != info.st_size)
		return {"file"};
	return parse_sync({bytes.data(), static_cast<size_t>(n)}, now_ns);
}
}  // namespace etrace::agent
