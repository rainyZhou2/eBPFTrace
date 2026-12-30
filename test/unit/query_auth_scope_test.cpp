#include <gtest/gtest.h>
#include <httplib.h>

#include <string_view>
#include <thread>

#include "platform/config.h"
#include "query/auth.h"
#include "query/http.h"
#include "query/site_directory.h"
#include "storage/memory/memory.h"

namespace etrace::query {
namespace {

TEST(SiteDirectory, RequiresUniqueJobOwnershipAndTlsOrigin) {
	const SiteRoute valid{"job", "site", "https://query.cluster:8443", 42};
	EXPECT_NO_THROW(valid.validate());
	EXPECT_THROW(SiteDirectory({valid, valid}), Error);
	for (const auto& value : {"http://query", "https://query/x", "https://user@query", "https://x:65536",
	                          "https://x?job=b", "https://x\\evil"}) {
		auto route = valid;
		route.query_origin = value;
		EXPECT_THROW(route.validate(), Error);
	}
}
constexpr std::string_view kPolicy = R"(
tokens: [operator]
basic_user: ops
basic_password: pw
scoped_tokens:
  - token: reader
    jobs: [train-1, infer.v2]
  - token: writer
    jobs: [train-1]
    read_only: false
)";

TEST(QueryAuthScope, PreservesAdministratorCredentialsAndRecognizesRestrictedBearers) {
	Auth auth(config::parse<AuthConfig>(kPolicy));
	EXPECT_TRUE(auth.authorize("Bearer operator"));
	EXPECT_TRUE(auth.authorize("Basic b3BzOnB3"));
	EXPECT_TRUE(auth.authorize("bearer reader"));
	EXPECT_TRUE(auth.authorize("Bearer writer"));
	EXPECT_FALSE(auth.authorize("Bearer reader2"));
	EXPECT_FALSE(auth.authorize(""));
	EXPECT_FALSE(auth.restricted("Bearer operator"));
	EXPECT_FALSE(auth.restricted("Basic b3BzOnB3"));
	EXPECT_FALSE(auth.restricted("Bearer wrong"));
	const auto* writer = auth.restricted("Bearer writer");
	ASSERT_NE(writer, nullptr);
	EXPECT_FALSE(writer->read_only);
	EXPECT_TRUE(writer->allows("train-1"));
	EXPECT_FALSE(writer->allows("infer.v2"));
}

TEST(QueryAuthScope, DefaultsToReadOnlyAndMatchesWholeJobIdentifiers) {
	auto config = config::parse<AuthConfig>("scoped_tokens: [{token: reader, jobs: [train-1, infer.v2]}]");
	Auth auth(config);
	const auto* reader = auth.restricted("bEaReR reader");
	ASSERT_NE(reader, nullptr);
	EXPECT_TRUE(reader->read_only);
	EXPECT_TRUE(reader->allows("train-1"));
	EXPECT_TRUE(reader->allows("infer.v2"));
	EXPECT_FALSE(reader->allows("TRAIN-1"));
	EXPECT_FALSE(reader->allows("train-11"));
	EXPECT_FALSE(reader->allows("train"));
	EXPECT_FALSE(reader->allows(""));
	config.allow_mtls = true;
	EXPECT_THROW(config.check(), Error);
}

TEST(QueryAuthScope, RejectsAmbiguousAndIncompletePolicies) {
	for (const char* policy : {
	             "scoped_tokens: [{token: reader, jobs: []}]",
	             "scoped_tokens: [{token: reader, jobs: [job], read_only: null}]",
	             "scoped_tokens: [{token: reader, jobs: [job], readonly: false}]",
	             "scoped_tokens: [{token: reader, jobs: [job, job]}]",
	             "scoped_tokens: [{token: reader, jobs: ['*']}]",
	             "scoped_tokens: [{token: reader, jobs: ['']}]",
	             "scoped_tokens: [{token: ' ', jobs: [job]}]",
	             "scoped_tokens: [{jobs: [job]}]",
	             "scoped_tokens: [{token: reader, jobs: [a]}, {token: reader, jobs: [b]}]",
	             "tokens: [reader]\nscoped_tokens: [{token: reader, jobs: [a]}]",
	             "allow_unauthenticated: true\nscoped_tokens: [{token: reader, jobs: [a]}]",
	     }) {
		EXPECT_THROW(Auth(config::parse<AuthConfig>(policy)), Error) << policy;
	}
}

TEST(QueryAuthScope, RestrictsRouteFamilyAndRejectsDuplicateCredentials) {
	storage::memory::Store store(storage::memory::Options{Duration(0)});
	Service svc(store);
	Handler handler(svc, nullptr,
	                HandlerOptions{HandlerConfig{7 * 24h, 15min, 24h, 4, 100}, config::parse<AuthConfig>(kPolicy),
	                               ratelimit::Policy{.enabled = false}, false},
	                log::Logger::discard());
	httplib::Server server;
	handler.routes(server);
	auto ok = [](const httplib::Request&, httplib::Response& res) { res.status = 204; };
	server.Get("/", ok);
	server.Get("/api/v1/targets", ok);
	server.Get("/api/v1/capabilities", ok);
	server.Get("/api/v1/diagnoses/example/graph", ok);
	server.Get("/api/v1/diagnoses-extra", ok);
	server.Get("/api/v1/targets/extra", ok);
	server.Post("/api/v1/diagnoses", ok);
	const int port = server.bind_to_any_port("127.0.0.1");
	ASSERT_GT(port, 0);
	std::jthread listener([&] { server.listen_after_bind(); });
	server.wait_until_ready();
	struct StopServer {
		httplib::Server& server;
		~StopServer() { server.stop(); }
	} guard{server};
	httplib::Client client("127.0.0.1", port);
	client.set_connection_timeout(2, 0);
	client.set_read_timeout(2, 0);
	const httplib::Headers reader{{"Authorization", "Bearer reader"}};
	const httplib::Headers writer{{"Authorization", "Bearer writer"}};
	auto check = [](const httplib::Result& result, int status) {
		ASSERT_TRUE(result);
		EXPECT_EQ(result->status, status);
	};
	check(client.Get("/"), 204);
	check(client.Get("/api/v1/targets"), 401);
	check(client.Get("/api/v1/targets", reader), 204);
	check(client.Get("/api/v1/capabilities", writer), 204);
	check(client.Get("/api/v1/diagnoses/example/graph", reader), 204);
	check(client.Post("/api/v1/diagnoses", reader, "{}", "application/json"), 403);
	check(client.Post("/api/v1/diagnoses", writer, "{}", "application/json"), 204);
	check(client.Get("/api/v1/offcpu/events", reader), 403);
	check(client.Get("/api/v1/offcpu/events", writer), 403);
	check(client.Get("/api/v1/traces/example/offcpu", reader), 403);
	check(client.Get("/api/v1/diagnoses-extra", reader), 403);
	check(client.Get("/api/v1/targets/extra", reader), 403);
	check(client.Get("/api/v1/targets",
	                 httplib::Headers{{"Authorization", "Bearer reader"}, {"authorization", "Bearer operator"}}),
	      401);
	check(client.Get("/api/v1/offcpu/events", httplib::Headers{{"Authorization", "Bearer operator"}}), 200);
}

}  // namespace
}  // namespace etrace::query
