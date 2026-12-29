import hashlib
import json
import random
import re
import time
from urllib.parse import urlencode

from .checks import Failure, SecureAPI, require, setting


def query():
    return SecureAPI(setting("ETRACE_QUERY_URL"), "/keys/ca.pem")


def check_auth(job):
    api = query()
    route = "/api/v1/diagnoses?" + urlencode({"job_id": job})
    api.request(route, expected=401)
    reader = setting("ETRACE_READER_TOKEN")
    result = api.request(route, reader)
    require(result.get("read_only") is True, "Expected a read-only job token")
    api.request(route + "-outside", reader, expected=403)


def select_target(plan, rows):
    expected = {"cpu": ("etrace.offcpu", "etrace-linux"), "gpu-training": ("etrace-cupti",),
                "nccl": ("etrace-nccl", "etrace-pytorch", "etrace-pytorch-fr"),
                "inference": ("etrace-workload", "etrace-pytorch"),
                "sdk-only": ("etrace-workload", "etrace-pytorch")}[plan["profile"]]
    candidates = []
    groups = {}
    for row in rows:
        event = row.get("event", {})
        if (row.get("host") not in plan["nodes"] or row.get("provider") not in expected or
                not event.get("source_instance") or not str(event.get("sequence", "")).isdecimal() or
                int(event["sequence"]) < 1 or int(row.get("time_ns", 0)) <= 0):
            continue
        if plan["profile"] == "nccl":
            key = tuple(row.get(name) for name in ("provider", "group", "membership_epoch", "sequence_namespace",
                                                   "collective_sequence", "operation"))
            if (row.get("kind") != "collective" or not all(isinstance(x, str) and x for x in key) or
                    type(row.get("rank")) is not int or row["rank"] < 0):
                continue
            groups.setdefault(key, []).append(row)
        elif row.get("kind") in ("wait", "observation", "execution", "activity", "workload_phase"):
            candidates.append(row)
    for members in groups.values():
        if len({m["host"] for m in members}) >= 2 and len({m["rank"] for m in members}) >= 2:
            candidates.extend(members)
    require(candidates, "No matching target. Check workload activity, SDK grants, rank membership and delivery")
    return max(candidates, key=lambda r: (-expected.index(r["provider"]), int(r["time_ns"])))


def validate_report(report, job, event):
    health = report.get("evidence_health", {})
    require(report.get("job_id") == job and report.get("target") == event and
            report.get("status") in ("COMPLETE", "PARTIAL") and int(report.get("graph_revision", 0)) > 0 and
            health.get("summary") and health.get("state") not in (None, "TARGET_MISSING", "CONFLICT") and
            "target_not_observed" not in report.get("unknown_reasons", []),
            "A verified report for the selected target was not published")


def diagnose(plan):
    api = query()
    job = plan["job"]
    writer = setting("ETRACE_WRITER_TOKEN")
    end = time.time_ns() - 1_000_000_000
    interval = dict(job_id=job, begin_ns=str(end - 60_000_000_000), end_ns=str(end))
    result = api.request("/api/v1/targets?" + urlencode(interval), writer)
    require(result.get("read_only") is False, "Expected a job writer token")
    target = select_target(plan, result["targets"])
    command = dict(interval, target=target["event"])
    key = hashlib.sha256(json.dumps(command, sort_keys=True).encode()).hexdigest()
    reply = api.request("/api/v1/diagnoses", writer, command, 202, key)
    identifier = reply.get("id", "")
    require(re.fullmatch("[a-f0-9]{64}", identifier), "Unexpected diagnosis ID")
    path = "/api/v1/diagnoses/" + identifier
    deadline = time.monotonic() + 60
    delay = 0.25
    while time.monotonic() < deadline:
        report = api.request(path, writer, timeout=min(5, max(0.1, deadline - time.monotonic())))
        if report.get("status") not in ("QUEUED", "RUNNING", "RETRYING"):
            validate_report(report, job, target["event"])
            revision = report["graph_revision"]
            index = report.get("evidence_refs", []).index(target["event"])
            params = urlencode(dict(revision=revision, type="nodes", offset=index, limit=1))
            graph = api.request(path + "/graph?" + params, writer)
            nodes = graph.get("nodes", [])
            require(graph.get("graph_revision") == revision and len(nodes) == 1 and
                    nodes[0].get("event") == target["event"] and nodes[0].get("host") == target["host"] and
                    nodes[0].get("provider") == target["provider"], "Graph target or revision mismatch")
            source = target["provider"]
            if target["provider"] == "etrace.offcpu":
                params = urlencode(dict(revision=revision, ref=nodes[0]["evidence_ref"]))
                raw = api.request(path + "/evidence?" + params, writer)
                event = raw.get("event", {})
                require(raw.get("status") == "AVAILABLE" and raw.get("graph_revision") == revision and
                        raw.get("evidence_ref") == nodes[0]["evidence_ref"] and event.get("node") == target["host"] and
                        event.get("pid") == plan["nodes"][target["host"]],
                        "Original wait unavailable or mismatched. Check raw event delivery and retention")
                require(event.get("stack"), "Missing blocked stack. Check unwind settings and process permissions")
                source += f" ({len(event['stack'])} blocked frames)"
            health = report["evidence_health"]
            return (f"{path}?revision={revision} {source} {report['status']} {health['state']}. "
                    f"{health['summary'][:512]} {health.get('action', '')[:512]}")
        time.sleep(min(max(0, deadline - time.monotonic()), delay * random.uniform(0.8, 1.2)))
        delay = min(3, delay * 2)
    raise Failure("Diagnosis timed out. Check Worker readiness, Lease and ClickHouse")
