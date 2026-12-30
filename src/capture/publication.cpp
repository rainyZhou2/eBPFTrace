#include "capture/publication.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#include <algorithm>
#include <charconv>
#include <chrono>

#include "platform/digest.h"
#include "recorder/history.h"

namespace etrace::capture {
namespace {
using namespace std::chrono;

std::string token(const std::string& digest, unsigned offset) {
	const auto position = std::to_string(offset);
	return position + "-" + sha256_hex(digest + "/" + position);
}

unsigned position(const std::string& digest, std::string_view cursor, unsigned count) {
	if (cursor.empty())
		return 0;
	unsigned index = 0;
	const auto end = cursor.data() + cursor.size();
	auto [ptr, error] = std::from_chars(cursor.data(), end, index);
	if (error != std::errc{} || ptr == end || index >= count || token(digest, index) != cursor)
		throw recorder::Conflict("cursor does not match result");
	return index;
}
}  // namespace

Publication open_publication(const std::filesystem::path& state, const recorder::pb::CaptureMetadata& scope,
                             const std::string& id, unsigned revision, std::string_view cursor, unsigned limit) {
	if (id.empty() || id.size() > 128 ||
	    id.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-") != id.npos ||
	    !revision || revision > 32 || limit > 128 || (!limit && !cursor.empty()))
		throw recorder::Conflict("invalid publication selector");
	const auto deadline = steady_clock::now() + 4s;
	const auto check = [&] {
		if (steady_clock::now() >= deadline)
			throw recorder::ArchiveLimit("result verification deadline exceeded");
	};
	Publication result;
	std::string request;
	for (unsigned n = 1; n <= revision; ++n) {
		check();
		const auto path =
		        state / (n == 1 ? "incidents" : "revisions") / (id + ".r" + std::to_string(n) + ".etrace");
		recorder::io::File fd;
		try {
			fd = recorder::io::open(path, O_RDONLY);
		} catch (const recorder::io::MissingFile&) {
			throw recorder::Conflict("incident revision unavailable");
		}
		struct stat info{};
		if (::fstat(fd.get(), &info) || !S_ISREG(info.st_mode) || info.st_uid != ::geteuid() ||
		    (info.st_mode & 0022))
			throw recorder::AccessDenied("unsafe result file");
		recorder::ArchiveReader reader(fd.get(), check);
		const auto& meta = reader.metadata();
		if (recorder::scope_key(meta) != recorder::scope_key(scope) || meta.incident_id() != id ||
		    meta.revision() != n || meta.request_id().empty() ||
		    (n > 1 && (meta.request_id() != request ||
		               std::ranges::find(meta.parent_digests(), result.digest) == meta.parent_digests().end())))
			throw recorder::AccessDenied("result outside local capture scope or revision chain");
		request = meta.request_id();
		result.digest = reader.id();
		if (n != revision)
			continue;
		if (!limit) {
			result.file = std::move(fd);
			continue;
		}
		const auto count = static_cast<unsigned>(reader.index().frames_size());
		auto i = position(result.digest, cursor, count);
		for (; i < count && result.frames.size() < limit; ++i) {
			const auto& frame = reader.index().frames(i);
			result.frames.push_back({frame.ordinal(), frame.stored_len(), frame.kind()});
		}
		if (i < count)
			result.next_cursor = token(result.digest, i);
	}
	return result;
}
}  // namespace etrace::capture
