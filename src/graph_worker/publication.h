#pragma once
#include "causality/partition/frontier.h"
#include "graph_worker/lease.h"
#include "storage/causality.h"

namespace etrace::causality {

namespace v2 {
class RevisionManifest;
}

class PublicationError : public Error {
public:
	explicit PublicationError(const char* reason, bool retry = false) : Error(reason), retryable(retry) {}
	const bool retryable;
};

struct ShardReceipt {
	std::string plan;
	std::vector<std::string> results;
	size_t reused = 0;
	partition::Frontier frontier;
	std::optional<v1::Diagnosis> folded;
	void write_frontier(v2::RevisionManifest&) const;
};

class RevisionStore {
public:
	RevisionStore(Repository& repository, std::string_view tenant, const Job& job);
	std::string read(ArtifactKind kind, const std::string& digest) const;
	std::string stage(ArtifactKind kind, std::string data) const;
	std::string seal(const v1::Diagnosis&, const ShardReceipt&) const;
	v1::Diagnosis recover(const Publication&, const v1::WindowInput&, const std::string& fingerprint) const;

private:
	Repository& repo_;
	std::string tenant_;
	const Job& job_;
};
}  // namespace etrace::causality
