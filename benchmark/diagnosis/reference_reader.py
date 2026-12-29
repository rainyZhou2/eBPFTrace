#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Read independently published evidence for one blind, isolated trial."""
import json
import os
import re
import stat
import sys

from fault_reference import PROFILES
from reference_observer import claims

_LIMIT = 1 << 20
_BINDING = ("id", "attempt", "family", "profile", "mode", "operation_id")
_FIELDS = {*_BINDING, "role", "source", "complete", "dropped", "clock_error_ns", "version",
           "records", "last_seq", "replay_digest"}


def require(condition):
    if not condition:
        raise ValueError("inconsistent experiment observations")


def counter(value):
    require(type(value) is int and 0 <= value < 1 << 63)
    return value


def unique(pairs):
    result = dict(pairs)
    require(len(result) == len(pairs))
    return result


def read_stream(root, query, role):
    name = f"{query['id']}.{query['attempt']}.{role}.json"
    fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC, dir_fd=root)
    with os.fdopen(fd, "rb") as stream:
        before = os.fstat(fd)
        require(stat.S_ISREG(before.st_mode) and before.st_nlink == 1 and 0 < before.st_size <= _LIMIT
                and before.st_uid in (0, os.geteuid()) and not before.st_mode & 0o077)
        content = stream.read(_LIMIT + 1)
        after = os.fstat(fd)
        require(len(content) == before.st_size == after.st_size and after.st_ctime_ns == before.st_ctime_ns)
    data = json.loads(content, object_pairs_hook=unique)
    require(data.keys() <= _FIELDS and data["role"] == role and counter(data["version"]) == 1
            and all(data[k] == v for k, v in query.items()) and data["complete"] is True
            and counter(data["dropped"]) == 0 and isinstance(data["source"], str) and data["source"]
            and all(isinstance(data[k], str) and 0 < len(data[k]) <= 256 for k in _BINDING))
    rows = data["records"]
    require(isinstance(rows, list) and len(rows) == counter(data["last_seq"]) <= 4096)
    for i, row in enumerate(rows, 1):
        require(counter(row["sequence"]) == i)
    return data


def monitor(rows, result):
    require(2 <= len(rows) <= 6)
    first, last = rows[0], rows[-1]
    require(first["kind"] == "before" and last["kind"] == "after" and isinstance(first["settings"], dict)
            and first["settings"] and first["settings"] == last["settings"])
    result["capture_count"] = counter(counter(last["captured"]) - counter(first["captured"]))
    result["restored_ns"] = counter(last["at_ns"])
    result["recovered"] = True
    result["observed_stages"] = []
    opened, closed = {}, set()
    for row in rows[1:-1]:
        stage, at = row["stage"], counter(row["at_ns"])
        require(isinstance(stage, str) and 0 < len(stage) <= 64 and stage not in closed)
        if row["kind"] == "begin":
            require(stage not in opened)
            opened[stage] = at
        else:
            require(row["kind"] == "end" and opened[stage] < at <= result["restored_ns"])
            result["observed_stages"].append(dict(stage=stage, begin_ns=opened.pop(stage), end_ns=at))
            closed.add(stage)
    require(not opened)


def measure(rows, result):
    family = result["family"]
    if family == "T1":
        events = {r["kind"]: r for r in rows}
        stages = {"send", "delivered", "consumed"}
        if result["profile"] == "rdma":
            stages.add("local_cqe")
        require(len(events) == len(rows) and events.keys() == stages)
        result.update(sender=events["send"]["node"], receiver=events["delivered"]["node"],
                      transport=events["send"].get("transport", result["profile"]))
        if "transport" in events["send"]:
            require(all(event["transport"] == result["transport"] for event in rows))
            result["observed_transport"] = True
        for name, event in events.items():
            expected = result["sender"] if name in ("send", "local_cqe") else result["receiver"]
            require(event["node"] == expected)
            result[name + "_ns"] = counter(event["at_ns"])
        return
    require(rows and rows[0]["kind"] == "metadata")
    fields = {"T0": ("groups", "framework_version", "gemm_verified"),
              "T2": ("world_size", "hardware", "model_digest", "data_digest", "effective_batch"),
              "T4": ("engine_version",), "T5": ("required_acks", "commit_ns", "consumed_ns")}
    fields["T3"] = fields["T2"] + ("schedule", "members")
    meta = rows[0]
    result.update({key: meta[key] for key in fields[family]})
    if family == "T2":
        for key in ("cpu_quota", "memory_reclaim"):
            if key in meta:
                samples = meta[key]
                result[key + "_delta"] = counter(counter(samples["after"]) - counter(samples["before"]))
    destinations = {"T0": {"rank": "timeline"}, "T2": {"rank": "steps"}, "T3": {"rank": "steps"},
                    "T4": {"client": "requests", "engine": "engine_events"}, "T5": {"target": "target_logs"}}
    columns = {"rank": ("rank", "begin_ns", "end_ns"), "target": ("io_id", "target", "attempt", "ack_ns"),
               "client": ("request_id", "arrival_ns", "first_ns", "last_ns", "tokens", "input_tokens"),
               "engine": ("request_id", "phase")}
    for row in rows[1:]:
        kind = row["kind"]
        bucket = destinations[family][kind]
        item = {key: row[key] for key in columns[kind]}
        if kind == "engine" and "at_ns" in row:
            item["at_ns"] = counter(row["at_ns"])
        if kind == "target" and "status" in row:
            require(row["status"] in ("SATISFIED", "ERROR", "TIMED_OUT", "CANCELLED"))
            item["status"] = row["status"]
        result.setdefault(bucket, []).append(item)
    require(all(result.get(key) for key in destinations[family].values()))


def observe(query):
    require(set(query) == {"id", "attempt"} and all(re.fullmatch("[a-f0-9]{32}", v) for v in query.values()))
    path = os.environ["ETRACE_REFERENCE_ROOT"]
    require(os.path.isabs(path))
    root = os.open(path, os.O_DIRECTORY | os.O_RDONLY | os.O_CLOEXEC | os.O_NOFOLLOW)
    try:
        info = os.fstat(root)
        require(info.st_uid in (0, os.geteuid()) and not info.st_mode & 0o077)
        streams = [read_stream(root, query, role) for role in ("monitor", "workload")]
        if os.environ.get("ETRACE_REFERENCE_QUERY") and streams[0]["mode"] != "off":
            binding = {k: streams[0][k] for k in (*_BINDING, "replay_digest") if k in streams[0]}
            streams.append(claims(os.environ["ETRACE_REFERENCE_QUERY"], path, binding))
        else:
            streams.append(read_stream(root, query, "diagnosis"))
    finally:
        os.close(root)
    sensor, workload, diagnosis = streams
    result = {k: sensor[k] for k in _BINDING}
    require(result["profile"] in PROFILES[result["family"]] and len({s["source"] for s in streams}) == 3)
    require(all(s[k] == v for s in streams for k, v in result.items()))
    if any("replay_digest" in s for s in streams):
        digest = workload["replay_digest"]
        require(re.fullmatch("[a-f0-9]{64}", digest) and all(s["replay_digest"] == digest for s in streams))
        result["replay_digest"] = digest
    result["clock_error_ns"] = max(counter(s["clock_error_ns"]) for s in streams)
    monitor(sensor["records"], result)
    measure(workload["records"], result)
    if "revision" in diagnosis:
        result["diagnosis"] = {k: diagnosis[k] for k in ("diagnosis_id", "revision", "snapshot")}
    result["confirmed_stages"] = []
    for claim in diagnosis["records"]:
        require(claim["kind"] == "claim" and claim["level"] in ("L0", "L1", "L2", "L3")
                and isinstance(claim["stage"], str) and 0 < len(claim["stage"]) <= 64)
        if claim["level"] in ("L2", "L3") and claim["stage"] not in result["confirmed_stages"]:
            result["confirmed_stages"].append(claim["stage"])
    return result


if __name__ == "__main__":
    try:
        request = sys.stdin.buffer.read(1025)
        require(len(request) <= 1024)
        output = json.dumps(observe(json.loads(request, object_pairs_hook=unique)), allow_nan=False).encode()
        require(len(output) < _LIMIT)
        sys.stdout.buffer.write(output + b"\n")
    except (OSError, KeyError, TypeError, ValueError, RecursionError, AttributeError, OverflowError):
        sys.exit(1)
