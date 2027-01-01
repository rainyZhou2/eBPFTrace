# SPDX-License-Identifier: Apache-2.0
"""Reingest the first paired trace from a fully verified CUPTI capture."""

import hashlib
import json
import re

from evidence import archive
from full_proof import check_capture, start
from inputs import identity, require


def select_targets(events, sample):
    selected = {}
    for event in events:
        if not sample["start_ns"] <= start(event) <= sample["end_ns"]:
            continue
        kind = event.get("activity", {}).get("activity_kind")
        if kind != "cuda_kernel":
            if event.get("synchronization", {}).get("action") != "CUDA_EVENT_GATE":
                continue
            kind = "cuda_event_gate"
        require(kind not in selected, "ambiguous CUPTI target")
        selected[kind] = event
    require(len(selected) == 2, "missing CUPTI target")
    return [((kind, identity(selected[kind])[1]), selected[kind]) for kind in ("cuda_kernel", "cuda_event_gate")]


def capture_cupti(directory, stem, job):
    match = re.fullmatch(r"([a-zA-Z0-9][a-zA-Z0-9_-]{0,63})-([01])", stem)
    require(match and job == "gpuab", "invalid CUPTI archive or job")
    for suffix, limit in ((".sha256", 1 << 20), (".tgz", 64 << 20)):
        path = directory / (stem + suffix)
        require(path.is_file() and not path.is_symlink() and 0 < path.stat().st_size <= limit, "invalid input")
    index = int(match[2])
    files = archive(directory, match[1], index)
    proof = check_capture(files, index)
    arm = json.loads(files["schedule.json"])[0].index("trace")
    prefix = f"0-{arm}-trace/trial/"
    raw = files[prefix + "events.jsonl"]
    events = [json.loads(row) for row in raw.splitlines()]
    require(len({identity(event) for event in events}) == len(events), "duplicate event")
    steps = map(json.loads, files[prefix + "steps.jsonl"].splitlines())
    sample = next(row for row in steps if not row["warmup"])
    cases = select_targets(events, sample)
    bounds = min(map(start, events)), max(map(start, events))
    metadata = dict(
        job=job,
        archive=stem,
        proof=proof,
        member=prefix + "events.jsonl",
        sha256=hashlib.sha256(raw).hexdigest(),
        events=len(events),
    )
    return {index: events}, metadata, cases, bounds
