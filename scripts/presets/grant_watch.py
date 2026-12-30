# SPDX-License-Identifier: Apache-2.0
"""Linux supervisor for one local recorder and one verified binding."""

import fcntl
import http.client
import os
from pathlib import Path
import signal
import stat
import subprocess
import sys
import threading
import time

from .allocation import SECOND, digest, fields, integer, require, token
from .grant_leases import bounded_time, checked, receipt_for, receipt_name
from .grant_store import read, write
from .lease_store import LeaseStore, RECEIPT, RECORD


def active_permit(state, uid, binding, now, monotonic):
    expiry = checked(state, uid)
    error = state["clock_error_ns"]
    slot = state["slots"].get(binding)
    if not slot or slot.get("revoked") is not False:
        return None
    permit = dict(slot["permit"])
    expected = permit.pop("grant_id")
    require(expected == digest(permit) and permit["binding_id"] == binding and
            permit["clock_error_ns"] == error, "unverified permit")
    permit["grant_id"] = expected
    remaining = min(expiry, integer(permit["not_after_ns"], "expiry")) - now - 2 * error
    if remaining <= SECOND or now < state["pulse_ns"] - 2 * error or now - error < permit["not_before_ns"]:
        return None
    return dict(schema="etrace.supervised-grant/v1", lease_uid=uid, permit=permit,
                monotonic_deadline_ns=monotonic + min(3 * SECOND, remaining))


def stop_recorder(child):
    if child.poll() is None:
        child.terminate()
        try:
            child.wait(timeout=2)
        except subprocess.TimeoutExpired:
            child.kill()
            child.wait(timeout=2)
    require(child.returncode is not None, "recorder withdrawal not observed")


class Supervisor:
    def __init__(self, store, acknowledgements, binding, path, command):
        self.store = store
        self.acks = acknowledgements
        self.binding = binding
        self.path = path
        self.command = command
        self.child = None
        self.journal = path.with_suffix(path.suffix + ".watch")
        self.state = dict(lease_uid=store.uid, binding_id=binding, sequence=0, active=None, stopped=None)
        if self.journal.exists():
            self.state = read(self.journal, trusted=True)
            fields(self.state, "lease_uid binding_id sequence active stopped state_digest", "confirmed")
            checksum = self.state.pop("state_digest")
            require(checksum == digest(self.state) and self.state.get("lease_uid") == store.uid and
                    self.state.get("binding_id") == binding and
                    self.state.get("active") is None, "previous recorder exit unconfirmed")
        elif path.exists():
            require(read(path, trusted=True).get("schema") == "etrace.grant-withdrawn/v1",
                    "missing supervisor journal for previously installed permit")
        self.disable()

    def persist(self):
        write(self.journal, dict(self.state, state_digest=digest(self.state)))

    def disable(self):
        write(self.path, {"schema": "etrace.grant-withdrawn/v1"})

    def start(self):
        if self.child is None:
            self.child = subprocess.Popen(self.command, stdin=subprocess.DEVNULL, close_fds=True)

    def revoke(self):
        if self.state["active"] is None:
            return
        self.disable()
        stop_recorder(self.child)
        self.child = None
        self.state["stopped"] = receipt_for(self.store.uid, self.state["active"])
        self.state["active"] = None
        self.persist()

    def publish_stop(self):
        receipt = self.state["stopped"]
        if receipt and self.state.get("confirmed") != receipt["grant_id"]:
            doc, prior = self.acks.fetch(RECEIPT)
            if prior != receipt:
                self.acks.commit(doc, RECEIPT, receipt)
            self.state["confirmed"] = receipt["grant_id"]
            self.persist()

    def reconcile(self, state, now, monotonic):
        envelope = active_permit(state, self.store.uid, self.binding, now, monotonic)
        seq = state["sequence"]
        require(seq >= self.state["sequence"], "regressed authority sequence")
        permit = envelope and envelope["permit"]
        previous = self.state["active"]
        if previous and permit != previous:
            self.revoke()
            self.publish_stop()
            return
        if permit and self.state["stopped"] and permit["fence"] <= self.state["stopped"]["fence"]:
            envelope = None
            permit = None
        elif permit and previous is None:
            self.state["active"] = permit
        if seq != self.state["sequence"] or permit != previous:
            self.state["sequence"] = seq
            self.persist()
        if envelope:
            require(time.monotonic_ns() < envelope["monotonic_deadline_ns"], "stale lease read")
            write(self.path, envelope)
        self.publish_stop()

    def run(self, clock, stop):
        try:
            while not stop.is_set():
                self.start()
                if self.child.poll() is not None:
                    raise ValueError("local recorder exited")
                try:
                    started = time.monotonic_ns()
                    _, state = self.store.fetch(RECORD)
                    require(state is not None, "missing grant ledger")
                    checked(state, self.store.uid)
                    now = bounded_time(clock, state["clock_error_ns"])
                except (OSError, ValueError, http.client.HTTPException, RecursionError) as exc:
                    self.revoke()
                    print("grant authority unavailable:", type(exc).__name__, file=sys.stderr)
                    stop.wait(1)
                    continue
                self.reconcile(state, now, started)
                stop.wait(0.5)
        finally:
            try:
                self.revoke()
            finally:
                if self.child is not None:
                    stop_recorder(self.child)


def watch(args):
    require(sys.platform == "linux", "grant watch requires Linux")
    config = read(args.config, trusted=True)
    require(isinstance(config, dict) and isinstance(config.get("static_grant"), dict),
            "watch requires local JSON with static_grant")
    policy = config["static_grant"]
    binding = token(policy.get("binding_id"))
    require(policy.get("lease_uid") == args.uid and isinstance(policy.get("file"), str),
            "watch authority mismatch")
    path = Path(policy["file"])
    require(path.is_absolute() and ".." not in path.parts and path.name, "unsafe permit path")
    folder, binary = path.parent.lstat(), args.agent.lstat()
    require(stat.S_ISDIR(folder.st_mode) and folder.st_uid == os.geteuid() and not folder.st_mode & 0o077,
            "watch directory must be private")
    require(args.agent.is_absolute() and stat.S_ISREG(binary.st_mode) and binary.st_uid in (0, os.geteuid())
            and not binary.st_mode & 0o022, "unsafe recorder binary")
    if path.exists():
        existing = read(path, trusted=True)
        require(existing.get("schema") in ("etrace.supervised-grant/v1", "etrace.grant-withdrawn/v1"),
                "refusing to replace another authority")
    command = [str(args.agent), "agent", "--local", "--config", str(args.config)]
    store = LeaseStore(args.name, args.uid)
    receipts = LeaseStore(receipt_name(args.uid, binding), args.receipt_uid)
    stop = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())
    flags = os.O_RDWR | os.O_CREAT | os.O_NONBLOCK | os.O_NOFOLLOW
    with os.fdopen(os.open(path.with_suffix(path.suffix + ".lock"), flags, 0o600), "rb+") as lock:
        info = os.fstat(lock.fileno())
        require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1 and info.st_uid == os.geteuid()
                and not info.st_mode & 0o077, "unsafe supervisor lock")
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        Supervisor(store, receipts, binding, path, command).run(args.clock, stop)
