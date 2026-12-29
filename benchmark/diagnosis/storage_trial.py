# SPDX-License-Identifier: Apache-2.0
"""Use application-level storage faults on private disposable target directories."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import random
import threading
import time

from allocation import delay, private, require, result


def _mount(path, fs):
    entries = Path("/proc/self/mountinfo").read_text().splitlines()
    mounts = [(len(row[4]), row[row.index("-")+1]) for row in (line.split() for line in entries)
              if path.is_relative_to(row[4])]
    return bool(mounts and max(mounts)[1] == fs)


def _write(path, data, before_sync=None):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "wb") as stream:
        require(stream.write(data) == len(data))
        stream.flush()
        if before_sync:
            before_sync()
        os.fsync(stream.fileno())
    if path.read_bytes() != data:
        raise OSError("object verification failed")


def _run(trial, root, targets, payload, prefix, events=None, expires_ns=None):
    case = trial["case"]
    spans = []
    required = 2 if case == "ec_quorum" else 1
    bypass = case in ("ec_quorum", "bypass")
    started = threading.Event()

    def inject():
        if expires_ns is not None:
            require(time.time_ns() + trial["delay_ms"] * 10**6 < expires_ns)
        if events:
            events.monitor.edge(case, True)
        try:
            started.set()
            spans.append(delay(trial))
        finally:
            if events:
                events.monitor.edge(case, False)

    def target(index, content, late=False):
        path = targets[index] / (prefix + "-" + str(index))
        issue = time.time_ns()
        _write(path, content, inject if late or case == "slow_target" else None)
        attempt = 2 if case == "retry" else 1
        if events:
            events.target(path, attempt, "SATISFIED")
        return dict(target=index, attempt=attempt, issue_ns=issue, ack_ns=time.time_ns(),
                    status="SATISFIED", bytes=len(content))

    start = time.time_ns()
    hits = []
    with ThreadPoolExecutor(max_workers=3) as workers:
        pending = None
        if bypass:
            late = payload if required == 1 else bytes(x ^ y for x, y in zip(payload[:4096], payload[4096:]))
            pending = workers.submit(target, required, late, True)
            if not started.wait(5):
                raise TimeoutError
        if case == "retry":
            # Reserve the exact target so the initial exclusive create fails without changing existing bytes.
            path = targets[0] / (prefix + "-0")
            _write(path, b"")
            issue = time.time_ns()
            try:
                _write(path, payload)
            except FileExistsError:
                if events:
                    events.target(path, 1, "ERROR")
                hits.append(dict(target=0, attempt=1, issue_ns=issue, ack_ns=time.time_ns(), status="ERROR"))
            else:
                raise ValueError("expected exclusive target collision")
            path.unlink()
            inject()
        stripes = [payload] if required == 1 else [payload[:4096], payload[4096:]]
        tasks = [workers.submit(target, i, part) for i, part in enumerate(stripes)]
        accepted = [task.result(timeout=10) for task in tasks]
        hits.extend(accepted)
        catalog = root / (prefix + "-commit")
        digest = hashlib.sha256(payload).hexdigest()
        content = json.dumps(dict(digest=digest, accepted=[r["target"] for r in accepted])).encode()
        _write(catalog, content, inject if case == "metadata" else None)
        directory = os.open(root, os.O_DIRECTORY | os.O_RDONLY | os.O_NOFOLLOW)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
        committed = time.time_ns()
        if events:
            events.published(catalog)
        meta = json.loads(catalog.read_bytes())
        require(meta["accepted"] == list(range(required)))
        reconstructed = b"".join((targets[i] / (prefix + "-" + str(i))).read_bytes() for i in meta["accepted"])
        require(hashlib.sha256(reconstructed).hexdigest() == meta["digest"] and reconstructed == payload)
        if events:
            events.verified()
        consumed = time.time_ns()
        if pending:
            late = pending.result(timeout=10)
            require(late["ack_ns"] > committed)
            hits.append(late)
    return start, consumed, spans, dict(operations=hits, required_acks=required, commit_ns=committed,
                                       consumed_ns=consumed, payload_digest=digest)


def run(trial, request, params, *, events=None):
    root = private(params["scratch"])
    assigned = params.get("target_roots")
    if assigned is not None:
        require(isinstance(assigned, list) and request["targets"] <= len(assigned) <= 3)
        targets = [private(item) for item in assigned]
        require(len(set(targets)) == len(targets))
    else:
        targets = [root] * request["targets"]
    roots = sorted({root, *targets})
    if trial["profile"] == "3fs":
        require(params["fstype"] in ("fuse.3fs", "fuse.hf3fs", "3fs", "hf3fs"))
        if not Path("/proc/self/mountinfo").exists() or not all(_mount(path, params["fstype"]) for path in roots):
            return None
    else:
        require(params["backend"] == "disposable_object_proxy")
    payload = random.Random(trial["workload_seed"]).randbytes(request["payload_bytes"])
    prefix = "etrace-" + trial["attempt"]

    def inspect():
        return dict(roots=[dict(device=path.stat().st_dev, directory=path.stat().st_ino,
                                present=(path / prefix).exists()) for path in roots])

    before = inspect()
    require(not any(item["present"] for item in before["roots"]))
    with ExitStack() as cleanup:
        for directory in roots:
            path = directory / prefix
            path.mkdir(mode=0o700)
            cleanup.callback(path.rmdir)
        destinations = [p / prefix for p in targets]
        for stem in ("warm", trial["id"]):
            for i, destination in enumerate(destinations):
                cleanup.callback((destination / (stem + "-" + str(i))).unlink, missing_ok=True)
            cleanup.callback((root / prefix / (stem + "-commit")).unlink, missing_ok=True)
        _run(dict(trial, case="control", delay_ms=0), root / prefix, destinations, payload, "warm")
        if events:
            events.monitor.sample("before")
        start, end, spans, measurements = _run(trial, root / prefix, destinations, payload, trial["id"], events,
                                                params.get("expires_ns"))
    if events:
        events.monitor.sample("after")
    return result(trial, request, before, inspect(), start, end, spans, **measurements)
