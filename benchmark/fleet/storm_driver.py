# SPDX-License-Identifier: Apache-2.0
"""Offline storm replay and independent audit of observed enhancement intervals."""

import argparse
from collections import Counter, defaultdict, deque
from pathlib import Path

from scale_plan import dimensions
from assurance import cli, config, identity, number, require, rows, save, token


class Quotas:
    def __init__(self, plan, hosts):
        _, shares = dimensions(plan)
        sites = sorted({h["cluster_uid"] for h in hosts})
        require(len(sites) <= len(shares), "unallocated site")
        self.sites = dict(zip(sites, shares))
        self.caps = plan["fleet"]["grant_limits"]
        self.hosts = {h["node_uid"]: h for h in hosts}
        require(len(self.hosts) == len(hosts), "duplicate host")
        self.jobs = defaultdict(set)
        for host in hosts:
            for job in host["jobs"]:
                key = identity(job, "tenant", "job_id", "job_attempt")
                self.jobs[key].add(host["node_uid"])
        self.used = Counter()
        self.peak = Counter()

    def budgets(self, row):
        uid = token(row["node_uid"], "node")
        host = self.hosts[uid]
        site = host["cluster_uid"]
        job = identity(row, "tenant", "job_id", "job_attempt")
        require(uid in self.jobs[job], "unauthorized job host")
        domains = set(host.get("domains", []))
        require(len(domains) <= 32, "too many overlapping domains")
        limits = {
            ("global",): self.caps["global"],
            ("cluster", site): self.sites[site],
            ("tenant", site, job[0]): self.caps["tenant_in_cluster"],
            ("host", uid): 1,
            ("job", *job): min(4, (len(self.jobs[job]) + 19) // 20),
            ("rack", site, host.get("rack") or "unknown"): self.caps["rack"],
        }
        for domain in domains:
            limits["domain", site, token(domain, "domain")] = self.caps["rack"]
        return limits

    def reserve(self, row):
        limits = self.budgets(row)
        for key, cap in limits.items():
            if self.used[key] >= cap:
                return key[0]
        for key in limits:
            self.used[key] += 1
            self.peak[key[0]] = max(self.peak[key[0]], self.used[key])
        return None

    def release(self, row):
        for key in self.budgets(row):
            require(self.used[key] > 0, "unbalanced withdrawal")
            self.used[key] -= 1


def replay(plan, hosts, requests):
    ledger = Quotas(plan, hosts)
    queues, seen = defaultdict(deque), {}
    declines = Counter()
    ordered = sorted(requests, key=lambda r: (-number(r.get("age", 0), "age"), r["request_id"]))
    for row in ordered:
        request = token(row["request_id"], "request")
        if request in seen:
            require(seen[request] == row, "conflicting request")
            declines["duplicate"] += 1
            continue
        seen[request] = row
        ledger.budgets(row)
        queues[row["tenant"]].append(row)
    active = deque(sorted(queues))
    selected = []
    while active:
        tenant = active.popleft()
        weight = number(plan["fleet"].get("weights", {}).get(tenant, 1), "weight", 1, 64)
        for _ in range(weight):
            if not queues[tenant]:
                break
            row = queues[tenant].popleft()
            reason = ledger.reserve(row)
            if reason:
                declines[reason] += 1
            else:
                selected.append(row["request_id"])
        if queues[tenant]:
            active.append(tenant)
    return dict(
        status="REPLAY",
        release_eligible=False,
        accepted=len(selected),
        selected=selected,
        declined=dict(declines),
        peak=dict(ledger.peak),
    )


def audit(plan, hosts, grants, *, begin_ns=1, end_ns=(1 << 63) - 1):
    ledger = Quotas(plan, hosts)
    ttl = plan["fleet"]["grant_ttl_seconds"] * 10**9
    events, ids, versions = [], {}, {}
    for row in grants:
        key = identity(row, "allocation_epoch", "grant_id")
        require(key not in ids, "repeated grant receipt")
        ids[key] = row
        start = number(row["active_ns"], "activation", 1)
        stop = number(row["withdrawn_ns"], "withdrawal", start + 1)
        deadline = number(row["not_after_ns"], "deadline", stop, start + ttl)
        number(row["issued_ns"], "issue", max(begin_ns, deadline - ttl), start)
        require(stop <= end_ns, "grant outside observation interval")
        number(row["binding_generation"], "generation", 1)
        require(
            row["authorized"] is True and row["probe_readback"] is True and row["baseline_restored"] is True,
            "unconfirmed grant",
        )
        events.extend(((start, 1, key), (stop, 0, key)))
    for _, activate, key in sorted(events):
        row = ids[key]
        if activate:
            host = row["node_uid"]
            version = number(row["fence"], "fence", 1)
            require(version > versions.get(host, 0), "stale owner")
            versions[host] = version
            reason = ledger.reserve(row)
            require(reason is None, f"quota exceeded at {reason}")
        else:
            ledger.release(row)
    return dict(observed=len(ids), peak=dict(ledger.peak))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("plan", type=Path)
    parser.add_argument("inventory", type=Path)
    parser.add_argument("requests", type=Path)
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    result = replay(config(args.plan), list(rows(args.inventory, count=10000)), list(rows(args.requests)))
    if args.out:
        save(args.out, result)
    return result


if __name__ == "__main__":
    raise SystemExit(cli(main))
