# SPDX-License-Identifier: Apache-2.0
import fcntl
import hashlib
import json
import os
import random
import secrets
import signal
import threading
import stat
import time

from etrace_allocator import inventory_digest
from etrace_capabilities import read_document

_LIMIT = 8 << 20


def _private(fd, mode):
    meta = os.fstat(fd)
    if (meta.st_uid != os.geteuid() or stat.S_IMODE(meta.st_mode) != mode
            or not (stat.S_ISREG(meta.st_mode) if mode == 0o600 else stat.S_ISDIR(meta.st_mode))
            or (mode == 0o600 and (meta.st_nlink != 1 or meta.st_size > _LIMIT))):
        raise ValueError("unsafe inventory feed")


def _store(root, name, data):
    payload = json.dumps(data, separators=(",", ":"), sort_keys=True).encode()
    if len(payload) > _LIMIT:
        raise ValueError("inventory journal full")
    temp = "." + secrets.token_hex(16)
    fd = os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600, dir_fd=root)
    try:
        with os.fdopen(fd, "wb") as out:
            out.write(payload)
            out.flush()
            os.fsync(fd)
        os.replace(temp, name, src_dir_fd=root, dst_dir_fd=root)
        os.fsync(root)
    finally:
        try:
            os.unlink(temp, dir_fd=root)
        except FileNotFoundError:
            pass


def register(directory, policy, config):
    if not os.path.isabs(directory):
        raise ValueError("absolute inventory directory required")
    tenant, job = policy["tenant"], policy["job_id"]
    name = hashlib.sha256((tenant + "\0" + job).encode()).hexdigest() + ".json"
    frame = dict(begin=policy["begin_ns"], end=policy["end_ns"], epoch=policy["inventory_epoch"],
                 sources=config["device_sources"])
    root = os.open(directory, os.O_DIRECTORY | os.O_NOFOLLOW | os.O_RDONLY)
    try:
        _private(root, 0o700)
        fcntl.flock(root, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=root)
        except FileNotFoundError:
            doc = dict(tenant=tenant, job=job, frames=[], version=1)
        else:
            with os.fdopen(fd, "rb") as source:
                _private(fd, 0o600)
                doc = json.loads(source.read(_LIMIT + 1))
        if (doc["tenant"], doc["job"], doc["version"]) != (tenant, job, 1):
            raise ValueError("inventory identity changed")
        current = frame["sources"][0]
        for prior in doc["frames"]:
            first = prior["sources"][0]
            if (first["host"], first["device"]) != (current["host"], current["device"]):
                continue
            if prior["begin"] < frame["end"] and frame["begin"] < prior["end"]:
                if all(prior[key] == value for key, value in frame.items()):
                    return
                raise ValueError("conflicting device inventory interval")
        if len(doc["frames"]) >= 4096:
            raise ValueError("inventory journal full")
        frame["published_ns"] = time.time_ns()
        doc["frames"].append(frame)
        _store(root, name, doc)
    finally:
        os.close(root)


def drain(directory, publish, stopped=lambda: False):
    if not os.path.isabs(directory):
        raise ValueError("absolute frame directory required")
    root = os.open(directory, os.O_DIRECTORY | os.O_NOFOLLOW | os.O_RDONLY)
    try:
        _private(root, 0o700)
        fcntl.flock(root, fcntl.LOCK_EX | fcntl.LOCK_NB)
        pending = []
        with os.scandir(root) as entries:
            for i, entry in enumerate(entries):
                if i >= 4096:
                    raise ValueError("frame directory full")
                if entry.name.endswith(".json") and not entry.name.startswith("."):
                    pending.append(entry.name)
        sent = 0
        for name in sorted(pending)[:32]:
            if stopped():
                break
            original = os.stat(name, dir_fd=root, follow_symlinks=False)
            frame = read_document(os.path.join(directory, name), 96 << 20)
            if name != inventory_digest(frame) + ".json":
                raise ValueError("frame digest mismatch")
            publish(frame)
            current = os.stat(name, dir_fd=root, follow_symlinks=False)
            if not os.path.samestat(original, current) or original.st_mtime_ns != current.st_mtime_ns:
                raise ValueError("frame replaced during publication")
            os.rename(name, name[:-5] + ".sent", src_dir_fd=root, dst_dir_fd=root)
            os.fsync(root)
            sent += 1
        return sent
    finally:
        os.close(root)


def follow(directory, publish):
    stopped = threading.Event()
    previous = {s: signal.signal(s, lambda *_: stopped.set()) for s in (signal.SIGINT, signal.SIGTERM)}
    try:
        failures = 0
        while not stopped.is_set():
            try:
                count = drain(directory, publish, stopped.is_set)
            except OSError:
                failures += 1
                if failures >= 6:
                    raise
                stopped.wait(random.uniform(.1, .2) * 2**failures)
            else:
                failures = 0
                if count < 32:
                    stopped.wait(.5)
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)
