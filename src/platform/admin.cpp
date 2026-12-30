#include <future>
#include <nlohmann/json.hpp>
#include "platform/http.h"
#include "platform/telemetry.h"

namespace etrace::telemetry {
Admin::Admin(AdminConfig cfg, const Registry& reg, log::Logger log)
    : cfg_(std::move(cfg)), reg_(reg), log_(std::move(log)) {
	if (cfg_.check_timeout <= Duration(0)) {
		cfg_.check_timeout = 2s;
	}
}

Admin::~Admin() = default;

void Admin::add_readiness_check(const std::string& name, Check c) {
	std::lock_guard lock(mu_);
	checks_[name] = std::move(c);
}

std::pair<int, std::string> Admin::ready() {
	std::map<std::string, Check> checks;
	{
		std::lock_guard lock(mu_);
		checks = checks_;
	}
	int status = 200;
	nlohmann::json result = nlohmann::json::object();
	for (auto& [name, check] : checks) {
		try {
			check(cfg_.check_timeout);
			result[name] = "ok";
		} catch (const std::exception& e) {
			status = 503;
			result[name] = e.what();
		}
	}
	return {status, result.dump()};
}

void Admin::run(std::stop_token st) {
	http::ServerConfig hc;
	hc.listen = cfg_.listen;
	hc.read_timeout = 5s;
	hc.write_timeout = 30s;
	http::Server srv("admin", hc, log_);
	auto& s = srv.server();
	s.Get("/metrics", [this](const httplib::Request&, httplib::Response& res) {
		res.set_content(reg_.text(), "text/plain; version=0.0.4; charset=utf-8");
	});
	s.Get("/healthz", [](const httplib::Request&, httplib::Response& res) { res.status = 200; });
	s.Get("/readyz", [this](const httplib::Request&, httplib::Response& res) {
		auto [status, body] = ready();
		http::write_json(res, status, body);
	});
	srv.run(st);
}

}  // namespace etrace::telemetry
