// SPDX-License-Identifier: Apache-2.0
#include "cupti_coverage.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#include <algorithm>
#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <format>
#include <stdexcept>
#include <utility>

namespace etrace::sdk {
namespace {
void publish_receipt(const std::string& path, const Json& value, bool replace = false) {
	const auto bytes = value.dump();
	if (bytes.size() > 32 << 20)
		throw std::length_error("coverage receipt too large");
	const auto parent = path.substr(0, path.rfind('/'));
	struct stat st{};
	if (lstat(parent.c_str(), &st) || !S_ISDIR(st.st_mode) || st.st_uid != geteuid() || (st.st_mode & 0022))
		throw std::invalid_argument("unsafe receipt directory");
	struct File {
		int fd;
		const char* name = nullptr;
		~File() {
			if (fd >= 0)
				::close(fd);
			if (name)
				::unlink(name);
		}
	} directory{::open(parent.c_str(), O_DIRECTORY | O_RDONLY | O_CLOEXEC | O_NOFOLLOW)};
	if (directory.fd < 0)
		throw std::runtime_error("invalid receipt directory");
	auto tmp = path + ".pending.XXXXXX";
	File file{::mkostemp(tmp.data(), O_CLOEXEC)};
	if (file.fd < 0)
		throw std::runtime_error("create coverage receipt failed");
	file.name = tmp.c_str();
	for (size_t offset = 0; offset < bytes.size();) {
		const auto written = ::write(file.fd, bytes.data() + offset, bytes.size() - offset);
		if (written < 0 && errno == EINTR)
			continue;
		if (written <= 0)
			throw std::runtime_error("coverage receipt write failed");
		offset += static_cast<size_t>(written);
	}
	if (::fsync(file.fd) || ::close(std::exchange(file.fd, -1)))
		throw std::runtime_error("coverage receipt flush failed");
	if (replace) {
		if (::rename(tmp.c_str(), path.c_str()))
			throw std::runtime_error("heartbeat publication failed");
		file.name = nullptr;
	} else if (::link(tmp.c_str(), path.c_str()))
		throw std::runtime_error("receipt already exists or publication failed");
	if (::fsync(directory.fd))
		throw std::runtime_error("coverage directory flush failed");
}
}  // namespace

CuptiCoverage::CuptiCoverage() : catalog_(load_device_catalog()) {
	if (const auto* path = std::getenv("ETRACE_COVERAGE_RECEIPT"); path && *path) {
		if (!supports(32)) {
			unsupported_ = true;
			return;
		}
		if (*path != '/' || std::strlen(path) > 1024 || catalog_.empty())
			throw std::invalid_argument("invalid coverage configuration");
		path_ = path;
	}
}

void CuptiCoverage::open(Publisher& out, uint64_t ns) {
	if (unsupported_)
		out.gap(1, "unsupported_contract");
	opened_ = ns;
}

void CuptiCoverage::device(Publisher& out, uint32_t ordinal, const std::string& uuid, const std::string& physical) {
	if (uuid.empty() || physical.empty() || devices_.size() >= 1024) {
		if (auto it = devices_.find(ordinal); it != devices_.end())
			it->second.invalid = true;
		out.gap(1, "cupti_missing_device_uuid");
		return;
	}
	const auto registration = catalog_.find(uuid);
	const bool known = registration != catalog_.end();
	const auto generation = known ? registration->second.generation : 0;
	const auto physical_generation = known ? registration->second.physical_generation : 0;
	const auto id = identity(uuid == physical ? "gpu" : "gpu_partition", uuid, generation, out.host());
	const auto parent = identity("gpu", physical, physical_generation, out.host());
	auto [it, added] = devices_.try_emplace(ordinal);
	auto& entry = it->second;
	if ((!added && (entry.scope != id || entry.parent != parent)) ||
	    (known && registration->second.physical_uuid != physical)) {
		entry.invalid = true;
		out.gap(1, "cupti_device_identity_changed");
		return;
	}
	if (!added)
		return;
	entry.scope = id;
	entry.parent = parent;
	if (path_.empty() || !known || registration->second.source.empty())
		return;
	for (const auto& [other, device] : devices_) {
		if (other != ordinal && device.scope == id) {
			entry.invalid = true;
			out.gap(1, "duplicate_device_ordinal");
			return;
		}
	}
	entry.epoch = registration->second.epoch;
	entry.source = std::make_unique<Publisher>("etrace-cupti", true, registration->second.source);
}

void CuptiCoverage::context(Publisher& out, uint32_t ordinal, uint32_t id) {
	if (path_.empty())
		return;
	if (!id || contexts_.size() >= 4096 || !contexts_.try_emplace(id, Context{ordinal}).second)
		out.gap(1, "cupti_context_reuse_or_capacity");
}

bool CuptiCoverage::registered(uint32_t ordinal) const {
	const auto it = devices_.find(ordinal);
	return it != devices_.end() && !it->second.invalid && json_uint(it->second.scope.at("generation"));
}

bool CuptiCoverage::peer_copy(uint32_t device, uint32_t peer, Json& resources) {
	const auto local = devices_.find(device);
	const auto remote = devices_.find(peer);
	if (local == devices_.end() || remote == devices_.end() || local->second.invalid || remote->second.invalid ||
	    local->second.scope == remote->second.scope || !json_uint(local->second.scope.at("generation")) ||
	    !json_uint(remote->second.scope.at("generation")))
		return false;
	auto endpoint = remote->second.scope;
	endpoint["kind"] = endpoint.at("kind") == "gpu" ? "peer_gpu" : "peer_gpu_partition";
	resources.push_back(std::move(endpoint));
	// Only the executing context owns this record. A silent peer cannot certify an idle window.
	if (remote->second.source)
		remote->second.peer_activity = true;
	return true;
}

void CuptiCoverage::synchronized(uint32_t id, uint64_t ns, uint64_t sequence) {
	if (auto it = contexts_.find(id); it != contexts_.end() && it->second.completed < ns) {
		it->second.completed = ns;
		it->second.sequence = sequence;
	}
}

void CuptiCoverage::send(Publisher& out, uint32_t ordinal, uint32_t context, Json fact, uint64_t ns) {
	auto it = devices_.find(ordinal);
	if (it == devices_.end() || it->second.invalid) {
		if (!path_.empty())
			out.gap(1, "cupti_unmapped_device");
		out.send(std::move(fact), ns);
		return;
	}
	auto& device = it->second;
	auto& resources = fact["resources"];
	if (context) {
		if (last_context_.id != context || last_context_.source != out.instance() ||
		    last_context_.host != out.host()) {
			auto key = std::format("{}:{}", out.instance(), context);
			last_context_ = {context, out.instance(), out.host(),
			                 identity("cuda_context", key, 1, out.host())};
		}
		resources.push_back(last_context_.resource);
	}
	resources.push_back(device.scope);
	if (device.parent != device.scope)
		resources.push_back(device.parent);
	if (!device.source) {
		out.send(std::move(fact), ns);
		return;
	}
	const auto found = contexts_.find(context);
	if (!opened_ || ns < opened_ || found == contexts_.end() || found->second.ordinal != ordinal ||
	    recorded_ >= 50000 || resources.size() > 32) {
		device.invalid = true;
		out.gap(1, "cupti_coverage_scope_or_budget");
		out.send(std::move(fact), ns);
		return;
	}
	const auto& activity = fact.at("activity");
	const auto end = json_uint(activity.at("end").at("raw_ns"));
	device.last_end = std::max(device.last_end, end);
	device.records.push_back(Json::array({activity.at("activity_kind"), ns, end}));
	++recorded_;
	if (!device.source->send(std::move(fact), ns))
		out.gap(1, "cupti_device_activity_dropped");
}

void CuptiCoverage::heartbeat(Publisher& out, uint64_t lost, bool invalidated) const {
	if (path_.empty() || !opened_)
		return;
	Json devices = Json::array();
	std::map<uint32_t, uint64_t> watermarks;
	for (auto& [_, ctx] : contexts_) {
		auto [it, added] = watermarks.try_emplace(ctx.ordinal, ctx.completed);
		if (!added)
			it->second = std::min(it->second, ctx.completed);
	}
	for (auto& [ordinal, d] : devices_) {
		if (!d.source)
			continue;
		const bool lost_receipt = !d.source->pulse() || d.source->receipt_errors() != 0;
		Json pulse = {{"source", d.source->instance()},
		              {"epoch", d.epoch},
		              {"last_seq", d.source->sequence()},
		              {"event_count", d.records.size()},
		              {"invalidated", invalidated || d.invalid || d.peer_activity || lost_receipt},
		              {"dropped", add_loss(std::max(lost, out.gaps()), d.source->dropped())}};
		if (watermarks[ordinal])
			pulse["watermark"] = out.stamp(watermarks[ordinal]);
		if (!out.send({{"contract_revision", 1},
		               {"resources", Json::array({d.scope})},
		               {"activity",
		                {{"activity_kind", "coverage_heartbeat"}, {"coverage_heartbeat", std::move(pulse)}}}},
		              unix_ns()))
			out.gap(1, "cupti_heartbeat_delivery_failed");
		devices.push_back({{"source", d.source->instance()},
		                   {"epoch", d.epoch},
		                   {"last_seq", d.source->sequence()},
		                   {"watermark_ns", watermarks[ordinal]},
		                   {"event_count", d.records.size()},
		                   {"invalidated", invalidated || d.invalid || d.peer_activity || lost_receipt},
		                   {"dropped", add_loss(std::max(lost, out.gaps()), d.source->dropped())}});
	}
	publish_receipt(path_ + ".heartbeat",
	                {{"state", "OPEN"},
	                 {"host_id", out.host()},
	                 {"job_id", out.job()},
	                 {"observed_ns", unix_ns()},
	                 {"devices", std::move(devices)}},
	                true);
}

void CuptiCoverage::finish(Publisher& out, uint64_t lost, bool invalidated) {
	if (path_.empty() || !opened_)
		return;
	heartbeat(out, lost, invalidated);
	Json receipts = Json::array();
	for (auto& [ordinal, device] : devices_) {
		if (invalidated || !device.source || !device.source->pulse(true) || device.source->receipt_errors() ||
		    device.invalid || device.peer_activity)
			continue;
		uint64_t watermark = UINT64_MAX;
		Json completed = Json::array();
		for (auto& [id, ctx] : contexts_) {
			if (ctx.ordinal != ordinal)
				continue;
			completed.push_back(
			        {{"context", id},
			         {"completed_ns", ctx.completed},
			         {"event", {{"source_instance", out.instance()}, {"sequence", ctx.sequence}}}});
			watermark = std::min(watermark, ctx.completed);
		}
		// Flush is a delivery operation. Every observed context needs its own successful application sync.
		if (completed.empty() || watermark <= opened_ || watermark < device.last_end)
			continue;
		receipts.push_back({{"job_id", out.job()},
		                    {"host_id", out.host()},
		                    {"device", device.scope},
		                    {"physical_device", device.parent},
		                    {"source", device.source->instance()},
		                    {"epoch", device.epoch},
		                    {"opened", out.stamp(opened_)},
		                    {"closed", out.stamp(unix_ns())},
		                    {"watermark", out.stamp(watermark)},
		                    {"first_seq", 1},
		                    {"last_seq", device.records.size()},
		                    {"event_count", device.records.size()},
		                    {"dropped", add_loss(std::max(lost, out.gaps()), device.source->dropped())},
		                    {"sampled", false},
		                    {"classes", {"compute", "copy", "communication"}},
		                    {"sync_contexts", std::move(completed)}});
		// The terminal receipt is the sole remaining owner after the encoder drains.
		receipts.back().emplace("records", std::move(device.records));
	}
	publish_receipt(path_, {{"receipts", std::move(receipts)}});
}
}  // namespace etrace::sdk
