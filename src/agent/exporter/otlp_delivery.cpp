#include <httplib.h>
#include <algorithm>
#include <cctype>
#include <format>
#include "agent/exporter/otlp.h"

namespace etrace::agent::otlp {
namespace {
using opentelemetry::proto::collector::profiles::v1development::ExportProfilesServiceResponse;
using opentelemetry::proto::collector::trace::v1::ExportTraceServiceResponse;

void check_rpc(const grpc::Status& status, std::string_view signal) {
	if (status.ok())
		return;
	const auto msg = std::format("otlp {} RPC status {}", signal, static_cast<int>(status.error_code()));
	switch (status.error_code()) {
		case grpc::StatusCode::CANCELLED:
		case grpc::StatusCode::DEADLINE_EXCEEDED:
		case grpc::StatusCode::ABORTED:
		case grpc::StatusCode::OUT_OF_RANGE:
		case grpc::StatusCode::UNAVAILABLE:
		case grpc::StatusCode::DATA_LOSS:
			throw Error(msg);
		default:
			throw PermanentError(msg);
	}
}

template <class Request, class Response, class Stub>
void send(std::stop_token stop, const Options& opts, const std::optional<HttpUrl>& base, Stub* stub,
          std::string_view signal, std::string_view path, const Request& request, Response& reply) {
	if (stop.stop_requested())
		throw Error("OTLP export cancelled");
	if (request.ByteSizeLong() > static_cast<size_t>(opts.max_send_msg_bytes))
		throw PermanentError(std::format("otlp {} exceeds send budget", signal));
	if (stub) {
		grpc::ClientContext ctx;
		ctx.set_deadline(std::chrono::system_clock::now() + opts.timeout);
		if (!opts.token.empty())
			ctx.AddMetadata("authorization", "Bearer " + opts.token);
		if (!opts.tenant_id.empty())
			ctx.AddMetadata("x-scope-orgid", opts.tenant_id);
		for (const auto& [k, v] : opts.headers) {
			auto key = k;
			std::ranges::transform(key, key.begin(),
			                       [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
			ctx.AddMetadata(key, v);
		}
		std::stop_callback cancel(stop, [&ctx] { ctx.TryCancel(); });
		check_rpc(stub->Export(&ctx, request, &reply), signal);
		return;
	}
	std::string body;
	if (!request.SerializeToString(&body))
		throw PermanentError("OTLP serialization failed");
	httplib::Client cli(base.value().origin(), opts.tls.cert_file, opts.tls.key_file);
	if (!opts.tls.ca_file.empty())
		cli.set_ca_cert_path(opts.tls.ca_file);
	cli.set_max_timeout(opts.timeout);
	cli.set_connection_timeout(opts.timeout);
	cli.set_read_timeout(opts.timeout);
	cli.set_write_timeout(opts.timeout);
	cli.set_payload_max_length(1 << 20);
	if (!opts.username.empty())
		cli.set_basic_auth(opts.username, opts.password);
	httplib::Headers headers(opts.headers.begin(), opts.headers.end());
	if (!opts.token.empty())
		headers.emplace("Authorization", "Bearer " + opts.token);
	if (!opts.tenant_id.empty())
		headers.emplace("X-Scope-OrgID", opts.tenant_id);
	std::stop_callback cancel(stop, [&cli] { cli.stop(); });
	if (stop.stop_requested())
		throw Error("OTLP export cancelled");
	auto result = cli.Post(base->path + std::string(path), headers, body, "application/x-protobuf");
	if (!result)
		throw Error(std::format("otlp {} transport: {}", signal, httplib::to_string(result.error())));
	if (result->status != 200) {
		const auto message = std::format("otlp {} HTTP status {}", signal, result->status);
		if (result->status == 429 || result->status == 502 || result->status == 503 || result->status == 504)
			throw Error(message);
		throw PermanentError(message);
	}
	if (!reply.ParseFromString(result->body))
		throw PermanentError(std::format("otlp {} invalid acknowledgement", signal));
}
}  // namespace

void Exporter::export_batch(std::stop_token stop, const model::Batch& batch) {
	if (batch.empty())
		return;
	Delivery state{batch.id};
	{
		std::lock_guard lock(pending_mutex_);
		if (!batch.id.empty() && pending_.batch_id == batch.id)
			state = std::exchange(pending_, {});
	}
	std::string retry;
	auto deliver = [&](bool& done, std::string_view signal, auto&& publish) {
		if (done)
			return;
		try {
			const auto rejected = publish();
			if (rejected != 0)
				throw PermanentError(std::format("otlp {} partial rejection: {}", signal, rejected));
			done = true;
		} catch (const PermanentError& e) {
			done = true;
			state.rejection += std::string(e.what()) + " ";
		} catch (const Error& e) {
			retry += std::string(e.what()) + " ";
		}
	};
	if (opts_.export_profiles)
		deliver(state.profiles_done, "profiles", [&]() -> int64_t {
			const auto request = build_profiles(batch);
			if (request.resource_profiles().empty())
				return 0;
			ExportProfilesServiceResponse reply;
			send(stop, opts_, http_base_, profiles_stub_.get(), "profiles", "/v1development/profiles",
			     request, reply);
			return reply.partial_success().rejected_profiles();
		});
	if (opts_.export_spans)
		deliver(state.traces_done, "traces", [&]() -> int64_t {
			const auto request = build_traces(batch);
			if (request.resource_spans().empty())
				return 0;
			ExportTraceServiceResponse reply;
			send(stop, opts_, http_base_, traces_stub_.get(), "traces", "/v1/traces", request, reply);
			return reply.partial_success().rejected_spans();
		});
	if (!retry.empty()) {
		std::lock_guard lock(pending_mutex_);
		pending_ = std::move(state);
		throw Error(retry);
	}
	if (!state.rejection.empty())
		throw PermanentError(state.rejection);
}
}  // namespace etrace::agent::otlp
