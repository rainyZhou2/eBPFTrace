#include "agent/exporter/grpc.h"

#include <algorithm>
#include <format>
#include <vector>

#include "wire/wire.h"

namespace etrace::agent::grpcexp {

namespace {

// Room for the batch's field tag and length prefix in PushRequest and for the
// "/<n>" suffix of a part id.
constexpr size_t kPartSlack = 32;
// Field tag and length prefix of one sample or event.
constexpr size_t kItemSlack = 6;

// split packs the samples and events of a batch into requests of at most
// limit bytes. Parts get ids derived from the batch id, so a retry after a
// partial failure resends the same parts and the collector deduplicates
// them. Items that do not fit in a request on their own are counted in
// dropped.
std::vector<etrace::v1::PushRequest> split(etrace::v1::Batch& full, size_t limit, size_t& dropped) {
	etrace::v1::Batch header;
	header.set_id(full.id());
	if (!full.evidence_job().empty() || full.resource().labels().contains("job_attempt")) {
		header.set_evidence_job(full.evidence_job());
		header.set_original_batch_id(full.original_batch_id().empty() ? full.id() : full.original_batch_id());
	}
	*header.mutable_resource() = full.resource();
	header.set_window_start_unix_nano(full.window_start_unix_nano());
	header.set_window_end_unix_nano(full.window_end_unix_nano());
	constexpr size_t kOffsetSlack = 6;
	const auto base = header.ByteSizeLong() + kPartSlack + (header.original_batch_id().empty() ? 0 : kOffsetSlack);

	std::vector<etrace::v1::PushRequest> parts;
	etrace::v1::PushRequest cur;
	size_t used = 0;
	auto flush = [&] {
		if (used == 0) {
			return;
		}
		cur.mutable_batch()->set_id(std::format("{}/{}", full.id(), parts.size()));
		parts.push_back(std::move(cur));
		cur = {};
		used = 0;
	};
	auto add = [&](auto& item, auto append) {
		size_t n = item.ByteSizeLong() + kItemSlack;
		if (base + n > limit) {
			if (!header.original_batch_id().empty())
				flush();
			dropped++;
			return;
		}
		if (base + used + n > limit) {
			flush();
		}
		if (used == 0) {
			*cur.mutable_batch() = header;
		}
		append(cur.mutable_batch())->Swap(&item);
		used += n;
	};
	for (auto& s : *full.mutable_offcpu()) {
		add(s, [](etrace::v1::Batch* p) { return p->add_offcpu(); });
	}
	uint32_t ordinal = full.event_offset();
	for (auto& e : *full.mutable_events()) {
		add(e, [ordinal](etrace::v1::Batch* part) {
			if (part->events().empty() && !part->original_batch_id().empty())
				part->set_event_offset(ordinal);
			return part->add_events();
		});
		++ordinal;
	}
	flush();
	return parts;
}

}  // namespace

void Options::validate() const {
	grpcx::ClientConfig::validate();
	if (timeout <= Duration(0)) {
		throw Error("timeout must be positive");
	}
}

void decode_fields(config::Fields& f, Options& o) {
	grpcx::decode_fields(f, static_cast<grpcx::ClientConfig&>(o));
	f("timeout", o.timeout);
}

Exporter::Exporter(Options o) : opts_(std::move(o)) {
	try {
		channel_ = grpcx::dial(opts_);
	} catch (const Error& e) {
		throw Error(std::format("dial collector: {}", e.what()));
	}
	stub_ = etrace::v1::IngestService::NewStub(channel_);
}

void Exporter::export_batch(std::stop_token st, const model::Batch& b) {
	etrace::v1::PushRequest req;
	wire::to_proto(b, *req.mutable_batch());
	auto limit = static_cast<size_t>(opts_.max_send_msg_bytes);
	if (req.ByteSizeLong() <= limit) {
		push(st, req);
		return;
	}
	size_t dropped = 0;
	for (const auto& part : split(*req.mutable_batch(), limit, dropped)) {
		push(st, part);
	}
	if (dropped) {
		throw PermanentError(
		        std::format("{} items of batch {} exceed max_send_msg_bytes {} on their own and were dropped",
		                    dropped, b.id, limit));
	}
}

void Exporter::push(std::stop_token st, const etrace::v1::PushRequest& req) {
	push(st, req, &etrace::v1::IngestService::Stub::Push);
}

causality::v1::PlanAssignment Exporter::poll_plan(std::stop_token st, const causality::v1::PlanRequest& request) {
	grpc::ClientContext ctx;
	ctx.set_deadline(std::chrono::system_clock::now() + std::min(opts_.timeout, Duration(2s)));
	if (!opts_.token.empty())
		ctx.AddMetadata("authorization", "Bearer " + opts_.token);
	std::stop_callback cancel(st, [&] { ctx.TryCancel(); });
	causality::v1::PlanAssignment out;
	auto status = stub_->PollPlan(&ctx, request, &out);
	if (!status.ok())
		throw Error(std::format("probe policy RPC failed ({})", static_cast<int>(status.error_code())));
	return out;
}

void Exporter::report_outcome(std::stop_token st, const causality::v1::PlanOutcome& outcome) {
	grpc::ClientContext ctx;
	ctx.set_deadline(std::chrono::system_clock::now() + std::min(opts_.timeout, Duration(150ms)));
	if (!opts_.token.empty())
		ctx.AddMetadata("authorization", "Bearer " + opts_.token);
	std::stop_callback cancel(st, [&ctx] { ctx.TryCancel(); });
	etrace::v1::PushResponse response;
	auto status = stub_->ReportPlanOutcome(&ctx, outcome, &response);
	if (status.error_code() == grpc::StatusCode::INVALID_ARGUMENT ||
	    status.error_code() == grpc::StatusCode::PERMISSION_DENIED)
		throw PermanentError("invalid or unauthorized plan outcome");
	if (!status.ok())
		throw Error(std::format("probe outcome RPC failed ({})", static_cast<int>(status.error_code())));
}

causality::v1::ContractCapabilities Exporter::capabilities(std::stop_token st) {
	grpc::ClientContext ctx;
	ctx.set_deadline(std::chrono::system_clock::now() + std::min(opts_.timeout, Duration(2s)));
	if (!opts_.token.empty())
		ctx.AddMetadata("authorization", "Bearer " + opts_.token);
	std::stop_callback cancel(st, [&ctx] { ctx.TryCancel(); });
	causality::v1::ContractCapabilities capabilities;
	auto status = stub_->GetCapabilities(&ctx, {}, &capabilities);
	if (!status.ok() && status.error_code() != grpc::StatusCode::UNIMPLEMENTED)
		throw Error("collector capability check unavailable");
	return capabilities;
}

void Exporter::export_facts(std::stop_token st, const causality::v1::FactBatch& batch) {
	if (batch.ByteSizeLong() > static_cast<size_t>(opts_.max_send_msg_bytes)) {
		throw PermanentError("causality fact batch exceeds the configured send limit");
	}
	if (std::ranges::any_of(batch.events(),
	                        [](auto& e) { return e.contract_revision() || e.payload_case() >= 32; })) {
		auto capabilities = this->capabilities(st);
		for (auto& e : batch.events())
			if (e.contract_revision() > capabilities.contract_revision() ||
			    (e.payload_case() >= 32 &&
			     std::ranges::find(capabilities.payload_tags(), static_cast<uint32_t>(e.payload_case())) ==
			             capabilities.payload_tags().end()))
				throw PermanentError("unsupported_contract");
	}
	push(st, batch, &etrace::v1::IngestService::Stub::PushFacts);
}

void Exporter::push(std::stop_token st, const auto& req, auto rpc) {
	etrace::v1::PushResponse resp;
	grpc::ClientContext ctx;
	ctx.set_deadline(std::chrono::system_clock::now() + opts_.timeout);
	if (!opts_.token.empty()) {
		ctx.AddMetadata("authorization", "Bearer " + opts_.token);
	}
	std::stop_callback cancel(st, [&ctx] { ctx.TryCancel(); });
	auto status = ((*stub_).*rpc)(&ctx, req, &resp);
	if (status.ok()) {
		return;
	}
	auto msg = std::format("rpc error: code = {} desc = {}", static_cast<int>(status.error_code()),
	                       status.error_message());
	switch (status.error_code()) {
		case grpc::StatusCode::INVALID_ARGUMENT:
		case grpc::StatusCode::UNIMPLEMENTED:
			throw PermanentError(msg);
		default:
			throw Error(msg);
	}
}

}  // namespace etrace::agent::grpcexp
