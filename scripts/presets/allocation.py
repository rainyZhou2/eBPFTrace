# SPDX-License-Identifier: Apache-2.0
"""Deterministic static grants from one trusted inventory and a batch of observations."""

from collections import Counter, defaultdict
from hashlib import sha256
from heapq import heappop, heappush
import json
import re


RESOURCES = ("events_per_second", "export_bytes_per_second", "rss_bytes",
             "map_bytes", "cpu_millis", "bpf_cpu_millis", "write_bytes_per_second")
SCOPE = ("authority", "site", "cluster_uid", "rack", "host_id", "boot_id",
         "tenant", "job_id", "job_attempt", "binding_id")
SECOND = 10**9


def require(ok, message):
    if not ok:
        raise ValueError(message)


def integer(value, name, minimum=1, maximum=2**63 - 2):
    require(type(value) is int and minimum <= value <= maximum, "invalid " + name)
    return value


def token(value):
    require(isinstance(value, str) and re.fullmatch(r"[a-zA-Z0-9_.-]{1,128}", value)
            and value not in (".", ".."), "invalid identifier")
    return value


def fields(obj, names, optional=""):
    required = set(names.split())
    require(isinstance(obj, dict) and required <= obj.keys() <= required.union(optional.split()),
            "missing or unknown fields")


def encoded(obj):
    return json.dumps(obj, separators=(",", ":"), sort_keys=True, allow_nan=False).encode()


def digest(obj):
    return sha256(encoded(obj)).hexdigest()


def vector(obj):
    fields(obj, " ".join(RESOURCES))
    return {key: integer(obj[key], key) for key in RESOURCES}


def scope(row):
    return row["tenant"], row["job_id"], row["job_attempt"]


class Inventory:
    def __init__(self, plan):
        fields(plan, "schema authority topology_version allocation_epoch not_before_ns not_after_ns "
               "max_ttl_seconds clock_error_ns slots resource_vector clusters domain_limits bindings", "weights")
        require(plan["schema"] == "etrace.static-grants/v1", "unknown allocation schema")
        token(plan["authority"])
        for key in ("topology_version", "allocation_epoch", "not_before_ns", "not_after_ns"):
            integer(plan[key], key, maximum=2**63 - 2)
        self.plan = plan
        error = integer(plan["clock_error_ns"], "clock error", 1, SECOND)
        integer(plan["max_ttl_seconds"], "TTL", 2, 300)
        require(4 * SECOND + 2 * error <= plan["not_after_ns"] - plan["not_before_ns"] <= 86400 * SECOND,
                "invalid permit window")
        self.total = integer(plan["slots"], "slots", 1, 10000)
        self.resources = vector(plan["resource_vector"])
        self.weights = self.mapping(plan.get("weights", {}), 64)
        self.domains = self.mapping(plan["domain_limits"], self.total)
        self.clusters, self.hosts, self.bindings, self.rack_limits = {}, {}, {}, {}
        self.jobs = defaultdict(set)
        self._clusters(plan["clusters"])
        self._bindings(plan["bindings"])

    @staticmethod
    def mapping(obj, limit):
        require(isinstance(obj, dict) and len(obj) <= 10000, "invalid limits")
        return {token(k): integer(v, "capacity", 1, limit) for k, v in obj.items()}

    def _clusters(self, rows):
        require(isinstance(rows, list) and 1 <= len(rows) <= 1024, "invalid clusters")
        for row in rows:
            fields(row, "site cluster_uid slots tenant_slots rack_slots resource_vector")
            uid = token(row["cluster_uid"])
            token(row["site"])
            require(uid not in self.clusters, "duplicate cluster")
            for key in ("slots", "tenant_slots", "rack_slots"):
                integer(row[key], key, maximum=self.total)
            vector(row["resource_vector"])
            self.clusters[uid] = row
        require(sum(c["slots"] for c in rows) <= self.total, "cluster slots exceed parent")
        for key in RESOURCES:
            require(sum(c["resource_vector"][key] for c in rows) <= self.resources[key],
                    "cluster allocations exceed " + key)

    def _bindings(self, rows):
        require(isinstance(rows, list) and 1 <= len(rows) <= 100000, "invalid bindings")
        boots = {}
        for raw in rows:
            fields(raw, "cluster_uid host_id boot_id tenant job_id job_attempt binding_id binding_generation "
                   "target_pid process_birth domains resource_vector", "rack gain cost distinguishes role")
            uid = token(raw["cluster_uid"])
            require(uid in self.clusters, "cluster not allocated")
            row = dict(raw, authority=self.plan["authority"], site=self.clusters[uid]["site"],
                       rack=raw.get("rack", "unknown"))
            for key in SCOPE:
                token(row[key])
            key, host = row["binding_id"], row["host_id"]
            require(key not in self.bindings, "duplicate binding")
            for name in ("binding_generation", "process_birth"):
                integer(row[name], name)
            integer(row["target_pid"], "target_pid", 1, 2**31 - 1)
            vector(row["resource_vector"])
            require(isinstance(row["domains"], list) and len(row["domains"]) <= 32, "invalid domains")
            domains = sorted(token(d) for d in row["domains"])
            require(len(set(domains)) == len(domains) and set(domains) <= self.domains.keys(),
                    "unknown or duplicate fault domain")
            state = uid, row["boot_id"], row["rack"], domains
            require(self.hosts.setdefault(host, state) == state and boots.setdefault(row["boot_id"], host) == host,
                    "conflicting host topology or aliased boot")
            rack = row["site"], row["rack"]
            cap = 1 if rack[1] == "unknown" else self.clusters[uid]["rack_slots"]
            self.rack_limits[rack] = min(cap, self.rack_limits.get(rack, cap))
            self.jobs[scope(row)].add(host)
            row["role"] = row.get("role", "affected")
            require(row["role"] in ("affected", "control"), "invalid candidate role")
            require(type(row.get("distinguishes", False)) is bool, "invalid discrimination flag")
            for name in ("cost", "gain"):
                integer(row.get(name, 1), name, 1, 10**9)
            self.bindings[key] = row

    def budgets(self, row):
        uid = row["cluster_uid"]
        c = self.clusters[uid]
        job = scope(row)
        yield ("global",), 1, self.total
        yield ("cluster", uid), 1, c["slots"]
        yield ("host", row["host_id"]), 1, 1
        yield ("tenant", uid, row["tenant"]), 1, c["tenant_slots"]
        yield ("job", *job), 1, min(4, (len(self.jobs[job]) + 19) // 20)
        rack = c["site"], row["rack"]
        yield ("rack", *rack), 1, self.rack_limits[rack]
        for domain in row["domains"]:
            yield ("domain", domain), 1, self.domains[domain]
        for name, used in row["resource_vector"].items():
            yield (name, uid), used, c["resource_vector"][name]
            yield (name,), used, self.resources[name]


def group_requests(inventory, requests):
    require(isinstance(requests, list) and 1 <= len(requests) <= 200000, "invalid request count")
    seen, grouped = {}, defaultdict(lambda: defaultdict(list))
    for req in requests:
        fields(req, "request_id binding_id cause_family time_bucket")
        key = token(req["request_id"])
        if key in seen:
            require(encoded(seen[key]) == encoded(req), "conflicting request identity")
            continue
        seen[key] = req
        binding = token(req["binding_id"])
        require(binding in inventory.bindings, "unauthorized binding")
        row = inventory.bindings[binding]
        group = (*scope(row), token(req["cause_family"]), row["site"], row["rack"],
                 integer(req["time_bucket"], "bucket"))
        grouped[group][binding].append(key)
    return grouped, len(requests) - len(seen)


def select(inventory, requests, waiting=None, reservations=()):
    groups, duplicates = group_requests(inventory, requests)
    waiting = waiting or {}
    queues, rejected, used, selected = defaultdict(list), Counter(), Counter(), []
    pending, covered, affected, controls = {}, set(), {}, set()
    seen, control_candidates = set(), defaultdict(list)
    observations = defaultdict(set)
    for row in reservations:
        for key, amount, limit in inventory.budgets(row):
            require(amount <= limit - used[key], "existing reservations exceed " + key[0])
            used[key] += amount
        covered.add((row["site"], row["rack"]))

    def independent(row):
        primary = affected.get(scope(row))
        if not primary or "unknown" in (row["rack"], primary["rack"]):
            return False
        if (row["site"], row["rack"]) == (primary["site"], primary["rack"]):
            return False
        if not set(row["domains"]).isdisjoint(primary["domains"]):
            return False
        return not observations[row["binding_id"]].isdisjoint(observations[primary["binding_id"]])

    def priority(row, age):
        job = scope(row)
        domain = row["site"], row["rack"]
        control = row["role"] == "control"
        needed = control and job not in controls and independent(row)
        rank = -1 if needed else 1 if control else 0
        return (-age, rank, domain in covered, not row.get("distinguishes", False),
                -(row.get("gain", 1) * 10**9 // row.get("cost", 1)), row["binding_id"])

    for group, candidates in groups.items():
        for key in candidates:
            observations[key].add((group[3], group[-1]))
            if key in seen:
                continue
            seen.add(key)
            row = inventory.bindings[key]
            age = integer(waiting.get(key, 0), "age", 0, 1000000)
            pending[key] = min(age + 1, 1000000)
            if row["role"] == "control":
                control_candidates[scope(row)].append((row, age))
            else:
                heappush(queues[row["tenant"]], priority(row, age))

    active = []
    for tenant in sorted(queues):
        heappush(active, (0, queues[tenant][0], tenant, 0))
    while active and used[("global",)] < inventory.total:
        _, _, tenant, count = heappop(active)
        queue = queues[tenant]
        while queue:
            item = heappop(queue)
            key = item[-1]
            row = inventory.bindings[key]
            new = priority(row, -item[0])
            if new > item:
                heappush(queue, new)
                continue
            domain = row["site"], row["rack"]
            job = scope(row)
            if row["role"] == "control" and (job in controls or not independent(row)):
                rejected["no_independent_control"] += 1
                continue
            checks = list(inventory.budgets(row))
            failure = next((k[0] for k, n, limit in checks if limit - used[k] < n), None)
            if failure:
                rejected[failure] += 1
                continue
            for k, n, _ in checks:
                used[k] += n
            covered.add(domain)
            if row["role"] == "affected":
                affected.setdefault(job, row)
                for control, age in control_candidates.pop(job, []):
                    heappush(queue, priority(control, age))
            else:
                controls.add(job)
            selected.append(row)
            del pending[key]
            count += 1
            break
        if queue:
            weight = inventory.weights.get(tenant, 1)
            heappush(active, (count * 1000000 // weight, queue[0], tenant, count))
    for controls_for_job in control_candidates.values():
        rejected["no_independent_control"] += len(controls_for_job)
    if active:
        rejected["global"] += sum(len(q) for q in queues.values())
    audit = [dict(scope=list(key), targets={k: sorted(v) for k, v in sorted(candidates.items())})
             for key, candidates in sorted(groups.items())]
    return selected, pending, dict(groups=audit, duplicates=duplicates, declined=dict(rejected))


def grant(plan, row):
    keys = (*SCOPE, "binding_generation", "process_birth", "target_pid", "resource_vector", "domains")
    data = {k: row[k] for k in keys}
    for name in ("topology_version", "allocation_epoch", "not_before_ns", "not_after_ns", "max_ttl_seconds", "clock_error_ns"):
        data[name] = plan[name]
    data.update(schema="etrace.static-grant/v1", fence=plan["allocation_epoch"])
    return dict(data, grant_id=digest(data))
