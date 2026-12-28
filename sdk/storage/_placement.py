# SPDX-License-Identifier: Apache-2.0
"""Map trusted immutable 3fs-sentinel frames and object placements without importing server code."""

from datetime import datetime, timezone
import re

from _records import digest, identity, number, require, token


def unix_ns(value):
    match = re.fullmatch(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d{1,9}))?(Z|[+-]\d\d:\d\d)", value)
    require(match, "invalid snapshot time")
    seconds, fraction, zone = match.groups()
    instant = datetime.fromisoformat(seconds + ("+00:00" if zone == "Z" else zone))
    delta = instant - datetime(1970, 1, 1, tzinfo=timezone.utc)
    return (delta.days * 86400 + delta.seconds) * 10**9 + int((fraction or "0").ljust(9, "0"))


def by_id(items):
    result = {}
    for item in items:
        key = token(item["id"])
        require(key not in result, "ambiguous snapshot identity")
        result[key] = item
    return result


def history(batch, pages, snapshot):
    require(0 < len(pages) <= 256, "missing pages or pagination budget")
    cursor, selected, header = 0, None, None
    for page in pages:
        require(cursor is not None and page["clusterId"] == batch.cluster and page["policyHash"] == batch.policy
                and number(page["options"].get("offset", 0), 0) == cursor, "history scope or offset mismatch")
        frame, = [frame for frame in page["frames"] if frame["snapshotHash"] == batch.snapshot]
        metadata = {k: frame.get(k) for k in ("observedAt", "configVersion", "complete", "missingReasons",
                                               "workloadTotal")}
        require((header is None or header == metadata) and unix_ns(frame["observedAt"]) == batch.observed
                and frame["configVersion"] == snapshot["configVersion"], "snapshot revision changed")
        header = metadata
        rows = frame["workloads"]
        total = number(frame["workloadTotal"], 0, 2000000)
        require(len(rows) <= 100 and cursor + len(rows) <= total, "invalid history page")
        for row in rows:
            if row["id"] == batch.job:
                require(selected is None and row["mapping"] == "Trusted" and row["causality"] == "Unknown",
                        "untrusted workload placement")
                selected = row
        cursor += len(rows)
        if cursor < total:
            require(rows and number(frame["nextOffset"]) == cursor, "invalid history cursor")
        else:
            require(not frame.get("nextOffset"), "unexpected history cursor")
            cursor = None
    require(cursor is None and selected is not None, "incomplete history")
    return selected, header


class Placement:
    def __init__(self, batch, capture):
        self.batch = batch
        self.devices = by_id(capture["targets"])
        self.backend = capture["backend"]
        self.chains = {}
        self.routes = {}
        self.mappings = set()
        self.history = None
        if self.backend == "3fs":
            self._threefs(capture)
        else:
            require(self.backend == "object", "unsupported storage backend")
            self.endpoint = token(capture["endpoint_scope"])
            self.quality(capture["complete"], capture["missing_reasons"])
            self.version = digest(self.endpoint, batch.generation)
            for route in capture["routes"]:
                require(route["endpoint_scope"] == self.endpoint, "unrelated endpoint")
                key = self.route_key(route)
                require(key not in self.routes, "ambiguous endpoint route")
                self.routes[key] = self.object_identity(route)
        for name in sorted(self.devices):
            host, target, device = self.endpoints(name)
            self.bind(host, target, "stored_on", device)
        for (_, _, name), obj in sorted(self.routes.items()):
            host, target, _ = self.endpoints(name)
            self.bind(host, obj, "served_by", target)
        for name, chain in sorted(self.chains.items()):
            for target_id in chain["orderedTargetIds"]:
                if target_id in self.devices:
                    host, target, _ = self.endpoints(target_id)
                    self.bind(host, self.chain(name), "served_by", target)

    def quality(self, complete, reasons):
        require(type(complete) is bool and isinstance(reasons, list) and len(reasons) <= 16,
                "invalid mapping quality")
        self.reasons = [token(reason) for reason in reasons]
        if not complete and not self.reasons:
            self.reasons.append("incomplete_snapshot")

    def _threefs(self, capture):
        snapshot = capture["snapshot"]
        batch = self.batch
        require(snapshot["apiVersion"] == "snapshot.storage.3fsrf.io/v1alpha1"
                and snapshot["clusterId"] == batch.cluster and unix_ns(snapshot["observedAt"]) == batch.observed,
                "incompatible 3fs snapshot")
        job, header = history(batch, capture["history_pages"], snapshot)
        self.history = {k: token(job[k]) for k in ("exposure", "coOccurrence", "causality")}
        batch.start = max(batch.start, unix_ns(job["windowStart"]))
        batch.stop = min(batch.stop, unix_ns(job["windowEnd"]))
        require(batch.start < batch.stop, "placement outside job window")
        self.table = by_id(snapshot["chainTables"])[job["chainTableId"]]
        require(self.table["version"] == job["tableVersion"], "table version mismatch")
        all_chains = by_id(snapshot["chains"])
        self.chains = {name: all_chains[name] for name in self.table["chainIds"]}
        members = {t for chain in self.chains.values() for t in chain["orderedTargetIds"]}
        targets = by_id(snapshot["targets"])
        entities = [snapshot, self.table, *self.chains.values()]
        for name, device in self.devices.items():
            target = targets[name]
            require(name in members and number(target["diskIndex"], 0) == number(device["diskIndex"], 0)
                    and target["nodeId"] == device["nodeId"] and target["physicalDevice"]
                    and target["physicalDevice"] == device["physicalDevice"], "device identity mismatch")
            entities.append(target)
        complete = header["complete"] is True and snapshot["configChangedDuringCapture"] is False
        complete &= all(item["quality"]["complete"] is True for item in entities)
        self.quality(complete, header["missingReasons"] or [])
        self.version = digest(batch.cluster, self.table["id"], self.table["version"], snapshot["configVersion"])

    def endpoints(self, name):
        d = self.devices[name]
        host = token(d["host"])
        require(d.get("kind", "nvme") in ("nvme", "ssd", "block_device"), "unknown device kind")
        return (host, identity("storage_target", host, name, d["target_generation"]),
                identity(d.get("kind", "nvme"), host, d["device"], d["device_generation"]))

    def chain(self, name):
        chain = self.chains[name]
        return identity("storage_chain", self.batch.cluster, digest(self.version, name, chain["version"]),
                        self.batch.generation)

    def bind(self, host, source, relation, target):
        b = self.batch
        key = digest(source, relation, target, b.policy, b.generation, b.start, b.stop)
        if key in self.mappings:
            return
        self.mappings.add(key)
        binding = dict(resource_a=source, relation=relation, resource_b=target, valid_from_ns=str(b.start),
                       valid_until_ns=str(b.stop), observed_at_ns=str(b.observed), snapshot_id=b.snapshot,
                       source="3fs-sentinel" if self.backend == "3fs" else "object-storage",
                       mapping_quality="candidate" if self.reasons else "authoritative", generation=str(b.generation),
                       cluster=b.cluster, policy_hash=b.policy, complete=not self.reasons, missing_reasons=self.reasons)
        b.emit(host, ("binding", key), b.observed, topology_binding=binding)

    def route_key(self, record):
        return token(record.get("wire_request_id", record["request_id"])), number(record["attempt"]), token(record["target"])

    def object_identity(self, record):
        part = None
        if "upload_id" in record:
            token(record["upload_id"])
            part = number(record["part_no"], 1, 10000)
        else:
            require("part_no" not in record, "part without upload")
        value = digest(self.endpoint, token(record["bucket_token"]), token(record["object_token"]),
                       token(record["version_id"]), record.get("upload_id"), part,
                       token(record.get("wire_request_id", record["request_id"])), number(record["attempt"]))
        return identity("storage_object", self.batch.cluster, value, self.batch.generation)

    def resources(self, request, service, target):
        scope = self.batch.cluster
        if self.backend == "3fs":
            if "threefs" in service:
                observed = service["threefs"]
                require(all(observed[k] == request[k] for k in (
                    "operation", "offset", "length", "chunk_id", "chain_id", "chain_version")),
                    "3FS RPC and target disagree")
            name = token(request["chain_id"])
            require(request["table_id"] == self.table["id"] and request["table_version"] == self.table["version"]
                    and request["chain_version"] == self.chains[name]["version"]
                    and service["target"] in self.chains[name]["orderedTargetIds"], "stale chain placement")
            return [self.chain(name), identity("file", scope, request["file_id"], request["file_generation"]),
                    identity("chunk", scope, request["chunk_id"], request["file_generation"])]
        require(service.get("operation", request["operation"]) == request["operation"], "object operation mismatch")
        for field in ("bucket_token", "object_token", "version_id", "upload_id", "part_no"):
            require(request.get(field) == service.get(field), "object route mismatch")
        obj = self.routes[self.route_key(service)]
        require(obj == self.object_identity(request), "request not in object placement")
        return [obj]
