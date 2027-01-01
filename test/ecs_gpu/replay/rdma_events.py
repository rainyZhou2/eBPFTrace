# SPDX-License-Identifier: Apache-2.0
"""Compare a two-host RC SEND capture to its exported Query edges."""

import hashlib
import re

from evidence import archive
from fabric import review
from fabric.send_node import uncertainty
from inputs import require

FILES = (
    "before.json",
    "after.json",
    "before.clock",
    "after.clock",
    "verbs.jsonl",
    "transfer.jsonl",
    "payload.bin",
    "result.json",
)
SEND_BYTES = 4096


def _participant(directory, job, index):
    stem = f"{job}-{index}"
    for ext, limit in ((".sha256", 65536), (".tgz", 2 << 20)):
        path = directory / (stem + ext)
        require(
            path.is_file() and not path.is_symlink() and 0 < path.stat().st_size <= limit,
            "invalid RDMA archive or manifest",
        )
    files = archive(directory, job, index)
    digests = {}
    for name in FILES:
        require(name in files and 0 < len(files[name]) <= 262144, "incomplete RDMA capture")
        digests[f"{stem}/{name}"] = hashlib.sha256(files[name]).hexdigest()
    result = review.parse(files["result.json"])
    require(
        result["kind"] == "closed"
        and review.integer(result["exit"], 0) == 0
        and review.integer(result["events"]) == 3,
        "incomplete RDMA participant",
    )
    for phase in ("before", "after"):
        require(
            uncertainty(files[phase + ".clock"].decode()) == review.integer(result[phase + "_error_ns"]),
            "clock observation mismatch",
        )
    return files, digests, review.integer(result["before_error_ns"])


def _records(data, maximum):
    lines = data.splitlines()
    require(
        0 < len(lines) <= maximum and all(0 < len(line) <= 65536 for line in lines),
        "unexpected RDMA record count or size",
    )
    return [review.parse(line) for line in lines]


def _streams(files):
    verbs = _records(files["verbs.jsonl"], 3)
    require(len(verbs) == 3 and all(e["provider"] == "etrace-rdma" for e in verbs), "missing verbs")
    transport = []
    for batch in _records(files["transfer.jsonl"], 2):
        require(batch["batch_id"] and len(batch["events"]) == 1, "invalid transport batch")
        event = batch["events"][0]
        require(event["provider"] == "etrace-transport", "invalid transport provider")
        transport.append(event)
    stages = [e["transfer_segment"]["stage"] for e in transport]
    require(stages in (["LOCAL_POST"], ["REMOTE_VISIBLE", "REMOTE_CONSUME"]), "invalid stage order")
    return verbs, transport, stages[0]


def _check_payload(segment, payloads):
    token = segment["transfer_id"]
    require(
        segment["operation"] == "SEND"
        and review.integer(segment["bytes"]) == SEND_BYTES
        and re.fullmatch("[0-9a-f]{32}", token),
        "unexpected SEND scope",
    )
    expected = bytes((ord(token[i % len(token)]) + i) & 255 for i in range(SEND_BYTES))
    require(all(p == expected for p in payloads), "SEND payload mismatch")


def capture_rdma(directory, job):
    require(re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}", job), "invalid RDMA job")
    sources, probes, digests, clocks, payloads = {}, [], {}, {}, []
    for index in (0, 1):
        files, hashes, error = _participant(directory, job, index)
        digests.update(hashes)
        before, after = review.parse(files["before.json"]), review.parse(files["after.json"])
        probes.append((before, after))
        payloads.append(files["payload.bin"])
        verbs, transport, role = _streams(files)
        require(role not in sources, "duplicate endpoint role")
        for name, stream in ((role, transport), (f"verbs{index}", verbs)):
            sources[name] = stream
            clocks[name] = before["host"], error

    endpoints = review.intervals(job, "rdma", probes)
    times, observed = [], set()
    for name, stream in sources.items():
        host, error = clocks[name]
        owner = stream[0]["id"]["source_instance"]
        for seq, event in enumerate(stream, 1):
            key = review.ref(event["id"])
            require(
                event["host_id"] == host
                and event["job_id"] == job
                and key not in observed
                and key == (owner, seq)
                and not event.get("gap")
                and len(event.get("resources", [])) <= 32,
                "foreign, duplicate or incomplete RDMA event",
            )
            observed.add(key)
            require(review.integer(event["stamp"]["uncertainty_ns"]) == error, "unbound event uncertainty")
            middle = review.stamp(event, endpoints)
            times.extend((middle - error, middle + error))
    visible, consumed = sources["REMOTE_VISIBLE"]
    _check_payload(consumed["transfer_segment"], payloads)
    metadata = dict(job=job, files_sha256=digests, events=len(observed), hosts=2, payload_bytes=SEND_BYTES)
    cases = [(("REMOTE_VISIBLE", 1), visible), (("REMOTE_CONSUME", 2), consumed)]
    return sources, metadata, cases, endpoints, (min(times), max(times))


def verify_rdma(folder, job, sources, cases, endpoints):
    events = {review.ref(e["id"]): e for rows in sources.values() for e in rows}
    inputs = review.Inputs()

    def graph(case):
        (stage, index), event = case
        target, revision, edges = inputs.graph(folder / f"{stage}-{index}", job)
        require(target == review.ref(event["id"]), "wrong RDMA target")
        return target, revision, edges

    post = review.ref(sources["LOCAL_POST"][0]["id"])
    visible, _, visible_edges = graph(cases[0])
    require((post, visible, "RELATION_TRANSFER_PAIR") in visible_edges, "missing semantic transfer edge")
    target, revision, edges = graph(cases[1])
    detail = review.rdma(events, target, edges, endpoints)
    return dict(status="EVIDENCE_VERIFIED", hardware_accepted=False, graph_revision=revision, **detail)
