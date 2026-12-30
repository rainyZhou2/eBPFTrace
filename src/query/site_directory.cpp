#include "query/site_directory.h"
#include <httplib.h>
#include <charconv>
#include <nlohmann/json.hpp>
#include "platform/http.h"
#include "platform/url.h"

namespace etrace::query {

void decode_fields(config::Fields& f, SiteRoute& route) {
	f("job", route.job)("cluster_uid", route.cluster_uid)("query_origin", route.query_origin)("routing_epoch",
	                                                                                          route.routing_epoch);
}

void SiteRoute::validate() const {
	const auto url = parse_http_url(query_origin);
	if (!valid_query_token(job) || !valid_query_token(cluster_uid) || !routing_epoch || !url ||
	    url->scheme != "https" || url->origin() != query_origin || url->host.size() > 259 ||
	    url->host.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789.-:") !=
	            std::string::npos)
		throw Error("invalid site route");
	const auto colon = url->host.find(':');
	const auto host = url->host.substr(0, colon);
	if (host.empty() || host.size() > 253 || host.front() == '.' || host.back() == '.' ||
	    host.find("..") != std::string::npos)
		throw Error("invalid site host");
	if (colon != std::string::npos) {
		uint16_t port = 0;
		auto end = url->host.data() + url->host.size();
		auto parsed = std::from_chars(url->host.data() + colon + 1, end, port);
		if (parsed.ec != std::errc{} || parsed.ptr != end || !port)
			throw Error("invalid site port");
	}
}
SiteDirectory::SiteDirectory(const std::vector<SiteRoute>& sites) {
	if (sites.size() > 4096)
		throw Error("too many site routes");
	for (const auto& site : sites) {
		site.validate();
		if (!sites_.emplace(site.job, site).second)
			throw Error("ambiguous site route");
	}
}

void SiteDirectory::routes(httplib::Server& server, const Auth& auth) const {
	if (sites_.empty())
		return;
	server.Get("/api/v1/site-route", [this, &auth](const httplib::Request& req, httplib::Response& res) {
		res.set_header("Cache-Control", "private, no-store");
		const auto job = req.get_param_value("job_id");
		if (req.get_param_value_count("job_id") != 1 || !valid_query_token(job) ||
		    req.get_param_value_count("routing_epoch") > 1)
			return http::write_json(res, 400, R"({"error":"invalid route request"})");
		const auto scope = auth.restricted(req.get_header_value("Authorization"));
		const auto it = sites_.find(job);
		if ((scope && !scope->allows(job)) || it == sites_.end())
			return http::write_json(res, 404, R"({"error":"site route not found"})");
		const auto& route = it->second;
		const auto epoch = std::to_string(route.routing_epoch);
		if (req.has_param("routing_epoch") && req.get_param_value("routing_epoch") != epoch)
			return http::write_json(res, 409, R"({"error":"site route changed"})");
		http::write_json(res, 200,
		                 nlohmann::json{{"job_id", job},
		                                {"cluster_uid", route.cluster_uid},
		                                {"routing_epoch", epoch},
		                                {"query_origin", route.query_origin}}
		                         .dump());
	});
}
}  // namespace etrace::query
