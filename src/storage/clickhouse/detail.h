#pragma once

#include <clickhouse/client.h>

#include <format>
#include <string_view>

#include "storage/clickhouse/clickhouse.h"

namespace etrace::storage::clickhouse {
namespace ch = ::clickhouse;

namespace detail {

using LcString = ch::ColumnLowCardinalityT<ch::ColumnString>;

inline std::string sql_string(std::string_view s) {
	std::string out = "'";
	for (char c : s) {
		if (c == '\'' || c == '\\') {
			out += '\\';
		}
		out += c;
	}
	return out + "'";
}

// string_at reads String and LowCardinality(String) columns alike; string
// functions applied to a LowCardinality column keep it LowCardinality.
inline std::string string_at(const ch::ColumnRef& col, size_t row) {
	if (auto s = col->As<ch::ColumnString>()) {
		return std::string(s->At(row));
	}
	if (auto lc = col->As<LcString>()) {
		return std::string(lc->At(row));
	}
	throw Error(std::format("clickhouse: column type {} is not a string", col->Type()->GetName()));
}

template <class T>
T number_at(const ch::ColumnRef& col, size_t row) {
	auto c = col->As<ch::ColumnVector<T>>();
	if (!c) {
		throw Error(std::format("clickhouse: unexpected column type {}", col->Type()->GetName()));
	}
	return c->At(row);
}

// Where accumulates a WHERE clause with typed query parameters.
struct Where {
	std::vector<std::string> conds;
	ch::QueryParams params;

	std::string param(const std::string& type, std::string value) {
		auto name = std::format("p{}", params.size());
		params[name] = std::move(value);
		return std::format("{{{}:{}}}", name, type);
	}

	std::string sql() const {
		if (conds.empty()) {
			return "";
		}
		std::string out = "WHERE ";
		for (size_t i = 0; i < conds.size(); i++) {
			if (i > 0) {
				out += " AND ";
			}
			out += conds[i];
		}
		return out;
	}
};

}  // namespace detail

// Lease returns its connection to the pool unless the query failed, in
// which case the connection may be mid-protocol and is dropped.
class Store::Lease {
public:
	Lease(Store& s, std::unique_ptr<ch::Client> c) : s_(s), c_(std::move(c)) {}
	Lease(Lease&& o) noexcept : s_(o.s_), c_(std::move(o.c_)), ok_(o.ok_), live_(o.live_) { o.live_ = false; }
	Lease(const Lease&) = delete;
	Lease& operator=(const Lease&) = delete;
	Lease& operator=(Lease&&) = delete;
	~Lease() {
		if (!live_) {
			return;
		}
		std::unique_ptr<ch::Client> back;
		if (ok_) {
			back = std::move(c_);
		}
		c_.reset();
		s_.give_back(std::move(back));
	}
	ch::Client* operator->() { return c_.get(); }
	void done() { ok_ = true; }

private:
	Store& s_;
	std::unique_ptr<ch::Client> c_;
	bool ok_ = false;
	bool live_ = true;
};

}  // namespace etrace::storage::clickhouse
