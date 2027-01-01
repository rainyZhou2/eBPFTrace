# SPDX-License-Identifier: Apache-2.0
"""Review one isolated-zone takeover on a dedicated, three-voter deployment."""

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "diagnosis"))
from assurance import cli, digest, encoded, identity, number, parse, read, require, save, sha, token

PHASES = ("healthy", "isolated", "takeover", "restored")
MAX_CAPTURE_NS = 60 * 10**9


def pinned(path, pin):
    data = read(path, 2 << 20)
    require(digest(data) == sha(pin), "artifact digest changed")
    return parse(data)


def validate_plan(p):
    require(p["schema"] == "etrace.zone-exercise/v1" and p["environment"] == "dedicated_hardware",
            "physical allocation required")
    identity(p, "run_id", "attempt_id", "cluster_uid", "victim", "tenant", "job")
    require(len(set(identity(p, "observer", "authority", "injector"))) == 3, "observer must be independent")
    for k in ("namespace", "api"):
        dns(p[k])
    number(p["api_port"], "Kubernetes port", 1, 65535)
    number(p["clock_error_ns"], "clock error", 1, 10**9)
    number(p["expires_ns"], "expiry", number(p["start_ns"], "start", 1) + 1)
    number(p["window_end_ns"], "end", number(p["window_begin_ns"], "begin", 1) + 1)
    sha(p["diagnosis_id"])
    hosts = p["hosts"]
    require(isinstance(hosts, list) and len(hosts) == 3, "exactly three registered voting hosts required")
    for key in ("node", "node_uid", "zone", "physical_host", "provider_id", "worker", "pod_uid",
                "holder", "keeper", "replica", "clickhouse"):
        require(len({token(h[key], key) for h in hosts}) == 3, "shared identity or domain: " + key)
    for key in ("node", "worker", "keeper", "clickhouse"):
        for h in hosts:
            dns(h[key])
    require(len({number(h["server_id"], "voter", 1, 2**31-1) for h in hosts}) == 3, "duplicate Keeper voter")
    for k in ("keeper_port", "clickhouse_port"):
        number(p[k], k, 1, 65535)
    require(p["victim"] in {h["node"] for h in hosts}, "unregistered victim")
    return p


def dns(value):
    require(re.fullmatch(r"[a-z0-9][a-z0-9.-]{0,251}[a-z0-9]|[a-z0-9]", token(value, "DNS name")),
            "invalid host or resource name")
    return value


def lease_name(p):
    key = ":".join(str(p[k]) for k in ("tenant", "job", "window_begin_ns", "window_end_ns", "diagnosis_id"))
    return "etrace-" + digest(key.encode())[:24]


def publication(plan, resource):
    meta, spec = resource["metadata"], resource["spec"]
    require(resource["apiVersion"] == "coordination.k8s.io/v1" and resource["kind"] == "Lease"
            and meta["name"] == lease_name(plan)
            and meta["namespace"] == plan["namespace"] and meta.get("deletionTimestamp") is None,
            "wrong or terminating Lease")
    identity(meta, "uid", "resourceVersion")
    record = parse(meta["annotations"]["etrace.io/publication"])
    sha(record["digest"])
    require(record["root"] == "", "staged publication requires additional root evidence")
    number(record["token"], "commit fence", 1, number(spec["leaseTransitions"], "fence", 1, 2**31-1))
    for field in ("revision", "cutoff"):
        number(record[field], field, 1)
    return record


def timestamp(value):
    require(isinstance(value, str) and len(value) <= 48, "invalid audit timestamp")
    stamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
    require(stamp.utcoffset() is not None, "missing audit timezone")
    delta = stamp - datetime(1970, 1, 1, tzinfo=timezone.utc)
    return (delta.days * 86400 + delta.seconds) * 10**9 + delta.microseconds * 1000


def audit_commit(plan, event, proof, uid, lower, upper):
    response = event["responseObject"]
    require(event["apiVersion"] == "audit.k8s.io/v1" and event["stage"] == "ResponseComplete"
            and event["verb"] == "update" and event["responseStatus"]["code"] == 200
            and event["objectRef"]["resource"] == "leases" and event["objectRef"]["namespace"] == plan["namespace"]
            and response["metadata"]["uid"] == uid
            and event["objectRef"]["name"] == lease_name(plan) and publication(plan, response) == proof
            and response["spec"]["leaseTransitions"] == proof["token"], "invalid commit audit")
    holder = response["spec"]["holderIdentity"]
    hosts = [h for h in plan["hosts"] if h["holder"] == holder]
    require(len(hosts) == 1 and event["user"]["extra"]["authentication.kubernetes.io/pod-uid"] ==
            [hosts[0]["pod_uid"]], "publisher identity mismatch")
    before = event["requestObject"]
    require(before["metadata"]["uid"] == uid and before["spec"]["holderIdentity"] == holder
            and publication(plan, before) == proof and before["spec"]["leaseTransitions"] == proof["token"]
            and before["metadata"]["resourceVersion"] != response["metadata"]["resourceVersion"],
            "missing CAS evidence")
    margin = plan["clock_error_ns"] + 1000
    require(lower + margin <= timestamp(event["requestReceivedTimestamp"]) <=
            timestamp(event["stageTimestamp"]) <= upper - margin, "commit outside independent observation")
    return hosts[0]["node"]


def verify_replica(storage, host, active, proof):
    state = storage["state"]
    require(state["replica_name"] == host["replica"] and state["is_readonly"] == 0
            and state["is_session_expired"] == 0 and state["total_replicas"] == 3
            and state["active_replicas"] == sum(active.values())
            and state["replica_is_active"] == active, "wrong replica membership or expired session")
    history = storage["history"]
    require(len(history) == proof["revision"] and len(history) <= 128, "missing or extra revisions")
    previous = 0
    for i, row in enumerate(history, 1):
        require(row["revision"] == i and row["variants"] == 1, "missing or conflicting revision")
        sha(row["publication_sha256"])
        previous = number(row["cutoff"], "cutoff", max(1, previous))
    require(previous == proof["cutoff"] and history[-1]["publication_sha256"] == proof["digest"],
            "replica and lease disagree")
    path = state["zookeeper_path"]
    require(isinstance(path, str) and path.startswith("/") and 1 < len(path) <= 1024, "invalid replica path")
    return path, encoded(history)


def verify_phase(plan, phase, record):
    require(record["phase"] == phase and record["cluster_uid"] == plan["cluster_uid"]
            and record["plan_sha256"] == digest(encoded(plan)), "wrong phase or cluster")
    proof = publication(plan, record["lease"])
    failed = plan["victim"] if phase in ("isolated", "takeover") else None
    active = {h["replica"]: int(h["node"] != failed) for h in plan["hosts"]}
    members = record["members"]
    require(set(members) == {h["node"] for h in plan["hosts"]}, "incomplete host census")
    leaders, replicas = [], set()
    for host in plan["hosts"]:
        member = members[host["node"]]
        require(all(member[k] == host[k] for k in ("node_uid", "zone", "provider_id", "pod_uid")),
                "placement changed")
        if host["node"] == failed:
            require(member["ready"] in ("Unknown", "False") and member["keeper"] is None
                    and member["storage"] is None and set(member["offline"]) == {"keeper", "clickhouse"}
                    and set(member["offline"].values()) <= {"tcp_timeout", "tcp_refused"},
                    "isolation not observed")
            continue
        require(member["ready"] == "True" and member["worker_ready"] is True and member["offline"] == {},
                "survivor unavailable")
        keeper = member["keeper"]
        require(keeper and keeper["server_id"] == host["server_id"] and member["storage"], "missing survivor")
        require(keeper["state"] in ("leader", "follower"), "Keeper state unsupported")
        if keeper["state"] == "leader":
            require(keeper["synced"] == sum(active.values()) - 1, "insufficient synchronized followers")
            leaders.append(host["node"])
        replicas.add(verify_replica(member["storage"], host, active, proof))
    require(len(leaders) == len(replicas) == 1, "split leadership or replica divergence")
    return proof, leaders[0], replicas.pop()


def review(plan, snapshots, commits):
    validate_plan(plan)
    lower = plan["start_ns"]
    expected_prior = None
    proofs, paths, histories, leaders, uids = [], set(), [], [], set()
    for phase in PHASES:
        row = snapshots[phase]
        start = number(row["started_ns"], "phase start", lower)
        lower = number(row["ended_ns"], "phase end", start+1, min(start+MAX_CAPTURE_NS, plan["expires_ns"]))
        require(row["prior_sha256"] == expected_prior, "broken snapshot chain")
        expected_prior = digest(encoded(row))
        proof, leader, (path, history) = verify_phase(plan, phase, row)
        proofs.append(proof)
        histories.append(history)
        paths.add(path)
        leaders.append(leader)
        uids.add(row["lease"]["metadata"]["uid"])
    require(len(uids) == len(paths) == 1 and leaders[0] == plan["victim"], "wrong leader or resource replacement")
    first, last = proofs[0], proofs[2]
    fences = [snapshots[phase]["lease"]["spec"]["leaseTransitions"] for phase in PHASES]
    require(fences == sorted(fences) and fences[1] < last["token"], "regressed or preexisting fence")
    require(first == proofs[1] and last == proofs[3] and first["revision"]+1 == last["revision"]
            and first["token"] < last["token"] and first["cutoff"] <= last["cutoff"]
            and first["digest"] != last["digest"], "no fenced takeover or unstable restoration")
    require(histories[0] == histories[1] and histories[2] == histories[3]
            and json.loads(histories[0]) == json.loads(histories[2])[:-1], "history changed")
    uid = uids.pop()
    require(len({token(c["auditID"], "audit ID") for c in commits}) == len(commits) == 2,
            "missing or replayed audit event")
    original = audit_commit(plan, commits[0], first, uid, plan["start_ns"], snapshots["healthy"]["started_ns"])
    replacement = audit_commit(plan, commits[1], last, uid, snapshots["isolated"]["ended_ns"],
                               snapshots["takeover"]["started_ns"])
    require(original == plan["victim"] and replacement != original, "no cross-zone change of publisher")
    return dict(schema="etrace.zone-review/v1", status="OBSERVED", run_id=plan["run_id"],
                attempt_id=plan["attempt_id"], revision=last["revision"], fencing_token=last["token"],
                commit_sha256=last["digest"], physical_domains=3, release_eligible=False)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("plan", type=Path)
    parser.add_argument("snapshots", type=Path)
    parser.add_argument("--plan-sha256", required=True)
    parser.add_argument("--restored-sha256", required=True)
    parser.add_argument("--commits", nargs=2, required=True, type=Path)
    parser.add_argument("--commit-sha256", nargs=2, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    plan = pinned(args.plan, args.plan_sha256)
    snapshots = {}
    pin = args.restored_sha256
    for phase in reversed(PHASES):
        snapshots[phase] = pinned(args.snapshots / f"{phase}.json", pin)
        pin = snapshots[phase]["prior_sha256"]
    events = [pinned(path, pin) for path, pin in zip(args.commits, args.commit_sha256)]
    result = review(plan, snapshots, events)
    result.update(plan_sha256=args.plan_sha256, restored_sha256=args.restored_sha256, commits=args.commit_sha256)
    return dict(status=result["status"], review_sha256=save(args.out, result))


if __name__ == "__main__":
    raise SystemExit(cli(main))
