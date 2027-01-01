# SPDX-License-Identifier: Apache-2.0
"""Verify a single vLLM scheduler capture and select original output event identities."""

from collections import defaultdict
import hashlib
import json
import re

from evidence import archive, receipt_audit
from inputs import identity, require


def read_trial(directory, stem, job, *, extra=()):
    match = re.fullmatch(r"([a-zA-Z0-9][a-zA-Z0-9_-]{0,63})-([01])", stem)
    require(match and re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}", job), "invalid inference path")
    for ext in (".sha256", ".tgz"):
        path = directory / (stem + ext)
        require(path.is_file() and not path.is_symlink(), "expected a regular archive and manifest")
        if ext == ".sha256":
            require(path.stat().st_size <= 1 << 20, "oversized archive manifest")
    files = archive(directory, match[1], int(match[2]))
    roots = [
        name.rpartition("/")[0]
        for name in files
        if re.fullmatch(r"(?:[a-zA-Z0-9_-]+/){0,8}events\.jsonl", name)
        and ("/" + match[1] + "/" + name).endswith("/" + job + "/events.jsonl")
    ]
    require(len(roots) == 1, "expected one inference run with this job ID")
    prefix = roots[0] + "/" if roots[0] else ""
    trial = {}
    for filename in ("events.jsonl", "receipts.jsonl", "result.json", *extra):
        key = prefix + filename
        require(key in files and files[key], "missing " + filename)
        trial[filename] = files[key]
    digests = {
        match[1] + "/" + prefix + key: hashlib.sha256(data).hexdigest() for key, data in trial.items()
    }
    return trial, digests


def check_streams(job, events, receipts):
    hosts = {e["host_id"] for e in events}
    require(len(hosts) == 1, "expected one scheduler host")
    host = hosts.pop()
    require(re.fullmatch(r"[a-zA-Z0-9._-]{1,128}", host), "invalid host")
    streams = {}
    counts = defaultdict(int)
    for event in events:
        source, sequence = identity(event)
        provider = event["provider"]
        require(
            event["job_id"] == job and streams.setdefault(source, provider) == provider, "wrong stream"
        )
        counts[source] += 1
        require(sequence == counts[source], "discontinuous sequence")
        if provider == "etrace-workload":
            payload = event.get("workload_phase") or event.get("batch_membership")
            require(payload and payload["run_key"] == job, "wrong workload")
        else:
            require(provider == "etrace-pytorch" and "observation" in event, "unexpected provider")
    closed = set()
    for receipt in receipts:
        require(
            receipt["job"] == job
            and receipt["host"] == host
            and receipt["provider"] == streams.get(receipt["source"]),
            "receipt identity mismatch",
        )
        source = receipt["source"]
        require(
            source not in closed
            and type(receipt["closed"]) is bool
            and all(type(receipt[k]) is int and receipt[k] >= 0 for k in ("sent", "last", "dropped")),
            "invalid receipt counters or ordering",
        )
        if receipt["closed"]:
            closed.add(source)
    audit = receipt_audit(events, receipts)
    require(
        not audit["receipt_drops"] and not audit["receipt_mismatches"] and not audit["gap_events"],
        "incomplete inference stream",
    )
    return audit


def output_targets(events, result):
    outputs = defaultdict(list)
    for event in events:
        stage = event.get("workload_phase", {})
        if stage.get("phase") != "OUTPUT":
            continue
        stream = outputs[stage["unit_key"]]
        require(
            stage["workload_kind"] == "vllm"
            and stage["result"] == "SATISFIED"
            and int(stage["token_index"]) == len(stream)
            and stage["output_tokens"] == 1,
            "invalid output progression",
        )
        stream.append(event)
    expected = {}
    for run in result["runs"]:
        for key, request in run["requests"].items():
            require(key not in expected, "duplicate request")
            expected[key] = request
    require(0 < len(outputs) <= 48 and outputs.keys() == expected.keys(), "request set mismatch")
    cases = []
    for index, (key, stream) in enumerate(outputs.items(), 1):
        actual = [int(e["stamp"]["normalized_ns"]) for e in stream]
        request = expected[key]
        require(
            2 <= len(actual) == request["output_tokens"]
            and actual == request["output_ns"]
            and all(a < b for a, b in zip(actual, actual[1:])),
            "output timestamps or count differ from runner",
        )
        cases.extend([(("FIRST_OUTPUT", index), stream[0]), (("LAST_OUTPUT", index), stream[-1])])
    return cases


def capture_inference(directory, stem, job):
    trial, digests = read_trial(directory, stem, job)
    result = json.loads(trial["result.json"], object_pairs_hook=unique_fields)
    require(
        result["status"] == "PASS"
        and result["mode"] == "etrace"
        and result["online"] is False
        and result["delivery"]
        and not any(result["delivery"].values()),
        "inference trial failed",
    )
    require(
        result["generated_weights"] is True
        or (
            result["generated_weights"] is False
            and re.fullmatch(r"[a-zA-Z0-9._-]{1,128}", result["model"])
            and re.fullmatch(r"[0-9a-f]{40}", result["revision"])
        ),
        "missing model provenance",
    )
    events = read_stream(trial["events.jsonl"])
    receipts = read_stream(trial["receipts.jsonl"])
    audit = check_streams(job, events, receipts)
    cases = output_targets(events, result)
    metadata = dict(
        job=job,
        archive=stem,
        hosts=1,
        files_sha256=digests,
        events=len(events),
        bytes=len(trial["events.jsonl"]),
        audit=audit,
        requests=len(cases) // 2,
        generated_weights=result["generated_weights"],
        tensor_parallel=result["tensor_parallel"],
        model=result.get("model"),
        revision=result.get("revision"),
        online=result["online"],
    )
    return {None: events}, metadata, cases


def unique_fields(pairs):
    record = dict(pairs)
    require(len(record) == len(pairs), "duplicate JSON field")
    return record


def read_stream(data):
    require(data.count(b"\n") <= 20000, "too many rows")
    lines = data.splitlines()
    require(
        len(lines) <= 20000 and all(0 < len(line) <= 65536 for line in lines),
        "invalid datagram size or count",
    )
    return [json.loads(line, object_pairs_hook=unique_fields) for line in lines]
