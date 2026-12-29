#include "query/auth.h"

#include <algorithm>
#include <set>
#include <utility>

#include "platform/error.h"

namespace etrace::query {

bool valid_query_token(std::string_view value) {
	return !value.empty() && value.size() <= 128 && std::ranges::all_of(value, [](unsigned char c) {
		return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '.' ||
		       c == '-' || c == '_';
	});
}

bool AccessScope::allows(std::string_view job) const {
	return std::ranges::find(jobs, job) != jobs.end();
}

void decode_fields(config::Fields& f, AccessScope& scope) {
	// The general decoder resets null booleans to false, which would grant writes.
	YAML::Node read_only(true);
	f("token", scope.token)("tenant", scope.tenant)("jobs", scope.jobs)("read_only", read_only)(
	        "cross_job_impacts", scope.cross_job_impacts);
	if (read_only.IsNull()) {
		config::fail(f.path() + ".read_only", "expected a boolean");
	}
	config::decode(read_only, scope.read_only, f.path() + ".read_only");
}

void decode_fields(config::Fields& f, AuthConfig& c) {
	f("realm", c.realm)("tokens", c.tokens)("scoped_tokens", c.scoped_tokens)("basic_user", c.basic_user)(
	        "basic_password", c.basic_password)("allow_unauthenticated", c.allow_unauthenticated);
}

void AuthConfig::check() const {
	if (!scoped_tokens.empty() && (allow_unauthenticated || allow_mtls)) {
		throw Error("query auth: scoped tokens require explicit HTTP credentials");
	}
	std::set<std::string_view> configured;
	for (const auto& token : tokens) {
		if (token.empty()) {
			throw Error("query auth: tokens must not contain an empty value");
		}
		configured.insert(token);
	}
	for (const auto& scope : scoped_tokens) {
		if (scope.token.empty() ||
		    std::ranges::any_of(scope.token,
		                        [](unsigned char c) { return c <= ' ' || c >= 127 || c == ','; }) ||
		    !configured.insert(scope.token).second) {
			throw Error("query auth: invalid or duplicate scoped token");
		}
		if (!scope.tenant.empty() && !valid_query_token(scope.tenant))
			throw Error("query auth: invalid scoped tenant");
		if (scope.jobs.empty()) {
			throw Error("query auth: scoped token requires at least one job");
		}
		std::set<std::string_view> jobs;
		for (const auto& job : scope.jobs) {
			if (!valid_query_token(job) || !jobs.insert(job).second) {
				throw Error("query auth: invalid or duplicate scoped job");
			}
		}
	}
	if (basic_user.empty() != basic_password.empty()) {
		throw Error("query auth: basic_user and basic_password must be set together");
	}
	if (realm.empty()) {
		throw Error("query auth: realm must not be empty");
	}
	if (allow_mtls || allow_unauthenticated) {
		return;
	}
	if (tokens.empty() && scoped_tokens.empty() && basic_user.empty()) {
		throw Error("query auth: configure tokens, basic credentials, mTLS, or allow_unauthenticated");
	}
}

Auth::Auth(AuthConfig config) : cfg_(std::move(config)), tokens_(cfg_.tokens) {
	cfg_.check();
	basic_enabled_ = !cfg_.basic_user.empty();
}

bool Auth::authorize(std::string_view authorization) const {
	if (anonymous()) {
		return true;
	}
	if (!cfg_.scoped_tokens.empty() && authorization.find(',') != std::string_view::npos) {
		return false;
	}
	if (basic_enabled_) {
		if (auto credentials = auth::basic_credentials(authorization)) {
			if (auth::constant_time_equal(credentials->user, cfg_.basic_user) &&
			    auth::constant_time_equal(credentials->password, cfg_.basic_password)) {
				return true;
			}
		}
	}
	if (!tokens_.empty() || !cfg_.scoped_tokens.empty()) {
		if (auto token = auth::bearer_token(authorization)) {
			return tokens_.contains(*token) || scope_for_token(*token);
		}
	}
	return false;
}

const AccessScope* Auth::scope_for_token(std::string_view token) const {
	const AccessScope* found = nullptr;
	for (const auto& scope : cfg_.scoped_tokens) {
		if (auth::constant_time_equal(token, scope.token)) {
			found = &scope;
		}
	}
	return found;
}

const AccessScope* Auth::restricted(std::string_view authorization) const {
	if (!cfg_.scoped_tokens.empty()) {
		if (auto token = auth::bearer_token(authorization)) {
			return scope_for_token(*token);
		}
	}
	return nullptr;
}

std::string Auth::challenge() const {
	return basic_enabled_ ? auth::basic_challenge(cfg_.realm) : auth::bearer_challenge(cfg_.realm);
}

}  // namespace etrace::query
