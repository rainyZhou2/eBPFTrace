# SPDX-License-Identifier: Apache-2.0
"""A bounded lease for dedicated test resources. No system paths or endpoints are discovered."""

import json
import os
from pathlib import Path
import stat
import time


def require(condition):
    if not condition:
        raise ValueError("invalid or inconsistent test allocation")


def unique(pairs):
    result = dict(pairs)
    require(len(result) == len(pairs))
    return result


def private(path):
    path = Path(path)
    info = path.lstat()
    require(path.is_absolute() and path.resolve(strict=True) == path and stat.S_ISDIR(info.st_mode)
            and info.st_uid == os.geteuid() and not info.st_mode & 0o077)
    return path


def read_json(path, limit=65536):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(fd)
        require(stat.S_ISREG(info.st_mode) and info.st_uid == os.geteuid() and info.st_nlink == 1
                and not info.st_mode & 0o077 and 0 < info.st_size <= limit)
        raw = stream.read(limit + 1)
        require(len(raw) == info.st_size)
    return json.loads(raw, object_pairs_hook=unique)


def lease(path, trial, timeout):
    if path is None:
        return None
    config = read_json(path)
    require(config["version"] == 1 and config["isolated"] is True and config["automatic_expiry"] is True
            and type(config["expires_ns"]) is int and 1 <= timeout <= 3600)
    key = trial["family"] + "/" + trial["profile"]
    if (config["expires_ns"] - time.time_ns() < timeout * 10**9 or trial["mode"] not in config["modes"]
            or key not in config["resources"]):
        return None
    params = config["resources"][key]
    require(isinstance(params, dict))
    return dict(params, expires_ns=config["expires_ns"])


def result(trial, request, before, after, start, end, spans, **observations):
    return dict(**trial, restored=before == after, before=before, after=after, start_ns=start, completion_ns=end,
                restored_ns=time.time_ns(), injected=spans, observations=dict(
                    operation_id=trial["id"], replay_digest=request["replay_digest"], **observations))


def delay(trial):
    begin = time.time_ns()
    time.sleep(trial["delay_ms"] / 1000)
    return dict(stage=trial["case"], begin_ns=begin, end_ns=time.time_ns())
