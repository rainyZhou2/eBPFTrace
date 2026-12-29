#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""One authorized T5 fixture request per dedicated allocation, over a private Unix socket."""

import argparse
import json
import os
from pathlib import Path
import socket
import time

from allocation import lease, private, read_json, require, unique
from isolated import _request, validate
from reference_observer import Feed, Monitor, TargetEvents
import storage_trial


def _trial(request):
    keys = ("family", "profile", "case", "id", "attempt", "mode", "measure", "warmup", "repeat", "seed",
            "workload_seed", "delay_ms")
    trial = {key: request[key] for key in keys}
    validate(trial)
    require(trial["family"] == "T5" and json.dumps(request, sort_keys=True, allow_nan=False) ==
            json.dumps(_request(trial), sort_keys=True, allow_nan=False))
    return trial


def execute(request, params, root, error, read_settings, read_count):
    trial = _trial(request)
    require(time.time_ns() + trial["delay_ms"] * 10**6 < params["expires_ns"])
    identity = {key: request[key] for key in ("id", "attempt", "family", "profile", "mode", "replay_digest")}
    identity["operation_id"] = request["io_id"]
    monitor = Monitor(Feed(root, "monitor", "target_monitor", error, identity=identity), read_settings, read_count)
    events = TargetEvents(Feed(root, "workload", "target_service", error, identity=identity), monitor)
    # A crash after admission leaves the attempt spent, even before a feed is sealed.
    spool = private(root)
    claim = spool / f"{trial['id']}.{trial['attempt']}.target.claim"
    fd = os.open(claim, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "w") as stream:
        json.dump(identity, stream)
        stream.flush()
        os.fsync(stream.fileno())
    parent = os.open(spool, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(parent)
    finally:
        os.close(parent)
    require(not events.feed.path.exists() and not monitor.feed.path.exists())
    result = storage_trial.run(trial, request, params, events=events)
    if result is not None:
        require(result["restored"] and time.time_ns() < params["expires_ns"])
        events.publish()
    return result


def serve(path, allocation, observer, timeout):
    private(path.parent)
    require(1 <= timeout <= 60)
    config = read_json(observer)
    root = private(config["directory"])
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as service:
        service.settimeout(timeout)
        service.bind(os.fspath(path))
        try:
            path.chmod(0o600)
            service.listen(1)
            client, _ = service.accept()
            with client:
                client.settimeout(timeout)
                with client.makefile("rb") as stream:
                    raw = stream.readline(8193)
                require(0 < len(raw) <= 8192 and raw.endswith(b"\n"))
                request = json.loads(raw, object_pairs_hook=unique)
                trial = _trial(request)
                params = lease(allocation, trial, timeout)
                result = None
                if params:
                    result = execute(request, params, root, config["clock_error_ns"],
                                     lambda: read_json(config["settings"]),
                                     lambda: read_json(config["counters"])["captured"])
                if result is None:
                    result = dict(id=trial["id"], attempt=trial["attempt"], profile=trial["profile"],
                                  status="UNAVAILABLE", started=False)
                client.sendall(json.dumps(result, allow_nan=False).encode() + b"\n")
        finally:
            path.unlink()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("fixture", "allocation", "observer"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--timeout", type=int, default=60)
    args = parser.parse_args()
    serve(args.fixture, args.allocation, args.observer, args.timeout)
