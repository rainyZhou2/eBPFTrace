# SPDX-License-Identifier: Apache-2.0
"""Issue one fenced generation while holding the site administrator's allocation lock."""

import fcntl
import json
import os
from pathlib import Path
import stat
import tempfile
import time

from .allocation import SECOND, Inventory, digest, encoded, fields, grant, integer, require, select


def unique(pairs):
    obj = {}
    for k, v in pairs:
        require(k not in obj, "duplicate JSON key")
        obj[k] = v
    return obj


def read(path, trusted=False):
    if trusted:
        parent = path.parent.lstat()
        require(stat.S_ISDIR(parent.st_mode) and parent.st_uid in (0, os.geteuid())
                and not parent.st_mode & 0o022, "unsafe authority directory")
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as f:
        st = os.fstat(f.fileno())
        require(stat.S_ISREG(st.st_mode) and st.st_size <= 64 << 20, "invalid or oversized input")
        if trusted:
            require(st.st_uid in (0, os.geteuid()) and not st.st_mode & 0o022 and st.st_nlink == 1,
                    "unsafe authority file")
        raw = f.read((64 << 20) + 1)
        after = os.fstat(f.fileno())
        require(0 < len(raw) == st.st_size == after.st_size and after.st_ctime_ns == st.st_ctime_ns,
                "invalid or changed input")
        return json.loads(raw.decode("utf-8"), object_pairs_hook=unique)


def sync_dir(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def write(path, record):
    raw = encoded(record) + b"\n"
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as f:
        try:
            f.write(raw)
            f.flush()
            os.fsync(f.fileno())
            os.replace(f.name, path)
            sync_dir(path.parent)
        except BaseException:
            Path(f.name).unlink(missing_ok=True)
            raise


def issue(policy, requests, ledger, out):
    inventory = Inventory(policy)
    topology = digest(dict(hosts=inventory.hosts,
                           sites={uid: c["site"] for uid, c in inventory.clusters.items()}))
    st = ledger.lstat()
    require(stat.S_ISDIR(st.st_mode) and st.st_uid == os.geteuid() and not st.st_mode & 0o077,
            "ledger must be a private directory owned by the issuer")
    flags = os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_RDWR
    with os.fdopen(os.open(ledger / "writer.lock", flags, 0o600), "rb+") as lock:
        st = os.fstat(lock.fileno())
        require(stat.S_ISREG(st.st_mode) and st.st_uid == os.geteuid() and st.st_nlink == 1 and
                not st.st_mode & 0o077, "unsafe issuer lock")
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        path = ledger / "allocation.json"
        previous = None
        if os.path.lexists(path):
            previous = read(path, trusted=True)
            fields(previous, "authority epoch topology_version topology_digest next_ns waiting state_digest")
            checksum = previous.pop("state_digest")
            require(checksum == digest(previous), "damaged allocation ledger")
            require(previous["authority"] == policy["authority"] and
                    integer(previous["epoch"], "epoch") < policy["allocation_epoch"] and
                    integer(previous["topology_version"], "version") <= policy["topology_version"] and
                    (previous["topology_version"] < policy["topology_version"] or
                     previous["topology_digest"] == topology) and
                    integer(previous["next_ns"], "expiry") <= policy["not_before_ns"] and
                    isinstance(previous["waiting"], dict), "stale epoch or overlapping allocation")
        else:
            require(policy["allocation_epoch"] == 1, "missing authoritative predecessor")
        selected, waiting, audit = select(inventory, requests, previous and previous["waiting"])
        require(policy["not_after_ns"] - policy["clock_error_ns"] > time.time_ns() + 3 * SECOND,
                "grant window expired")
        next_ns = policy["not_after_ns"] + policy["clock_error_ns"] + SECOND
        integer(next_ns, "fenced expiry")
        out.mkdir(mode=0o700)
        # Commit the entire window before any permit can escape the writer.
        state = dict(authority=policy["authority"], epoch=policy["allocation_epoch"], topology_digest=topology,
                     topology_version=policy["topology_version"], next_ns=next_ns, waiting=waiting)
        write(path, dict(state, state_digest=digest(state)))
        receipts = []
        for row in selected:
            data = grant(policy, row)
            filename = data["grant_id"] + ".json"
            write(out / filename, data)
            receipts.append(dict(host_id=row["host_id"], binding_id=row["binding_id"], file=filename))
        write(out / "index.json", dict(schema="etrace.allocation-index/v1", inventory_digest=digest(policy),
                                       next_ns=next_ns, permits=receipts, **audit))
        return receipts


def allocate(args):
    policy = read(args.inventory, trusted=True)
    issue(policy, read(args.requests), args.ledger, args.out)
