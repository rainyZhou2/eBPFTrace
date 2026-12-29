#pragma once

#include <string>
#include <string_view>
#include <vector>

#include "platform/auth.h"
#include "platform/config.h"

namespace etrace::query {

bool valid_query_token(std::string_view value);

struct AccessScope {
	std::string token;
	std::vector<std::string> jobs;
	bool read_only = true;
	bool cross_job_impacts = false;
	std::string tenant{};

	bool allows(std::string_view job) const;
};

struct AuthConfig {
	std::string realm = "etrace";
	std::vector<std::string> tokens;
	std::string basic_user;
	std::string basic_password;
	bool allow_unauthenticated = false;
	bool allow_mtls = false;
	std::vector<AccessScope> scoped_tokens;

	void check() const;
};

void decode_fields(config::Fields& f, AccessScope& scope);
void decode_fields(config::Fields& f, AuthConfig& c);

class Auth {
public:
	explicit Auth(AuthConfig config);

	bool authorize(std::string_view authorization) const;
	// Only authorized requests may interpret a null scope as unrestricted.
	const AccessScope* restricted(std::string_view authorization) const;
	std::string challenge() const;
	bool anonymous() const { return cfg_.allow_unauthenticated || cfg_.allow_mtls; }

private:
	const AccessScope* scope_for_token(std::string_view token) const;
	AuthConfig cfg_;
	auth::TokenSet tokens_;
	bool basic_enabled_ = false;
};

}  // namespace etrace::query
