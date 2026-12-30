#include "agent/exporter/grpc.h"

#include <algorithm>
#include <format>
#include <vector>

#include "wire/wire.h"

namespace etrace::agent::grpcexp {

namespace {
void pace_recovery(const Options& options, int64_t time, size_t bytes) {
	if (!options.recovery)
		return;
	const auto current = now();
	if ((time <= unix_nano(current - 10s) || time > unix_nano(current)) &&
	    !options.recovery->admit(delivery::RecoveryBudget::Clock::now(), bytes))
		throw Error("recovery rate limited");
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
	pace_recovery(opts_, req.batch().window_end_unix_nano(), req.ByteSizeLong());
	auto limit = static_cast<size_t>(opts_.max_send_msg_bytes);
	if (req.ByteSizeLong() <= limit) {
		push(st, req);
		return;
	}
	size_t dropped = 0;
	for (const auto& part : delivery::split_batch(*req.mutable_batch(), limit, dropped)) {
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
	if (opts_.traffic)
		opts_.traffic->exported.fetch_add(request.ByteSizeLong());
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
	if (opts_.traffic)
		opts_.traffic->exported.fetch_add(outcome.ByteSizeLong());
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
	pace_recovery(opts_, batch.events().empty() ? 0 : batch.events(0).stamp().normalized_ns(),
	              batch.ByteSizeLong());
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
	if (opts_.traffic)
		opts_.traffic->events.fetch_add(batch.events_size());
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
	if (opts_.traffic)
		opts_.traffic->exported.fetch_add(req.ByteSizeLong());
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
