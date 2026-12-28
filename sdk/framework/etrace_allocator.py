# SPDX-License-Identifier: Apache-2.0
"""Bounded read-only intake of an allocator's authoritative owner journal on Linux."""

import hashlib
import json
import os
import secrets
import socket
import struct
import time

from etrace_owners import _integer


def inventory_digest(inventory):
    return hashlib.sha256(json.dumps(inventory, separators=(",", ":"), sort_keys=True,
                                     allow_nan=False).encode()).hexdigest()


def _verify_peer(connection, policy):
    if not hasattr(socket, "SO_PEERCRED"):
        raise ValueError("allocator peer credentials unavailable")
    peer = policy["allocator_peer"]
    raw = connection.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize("iII"))
    pid, uid, _ = struct.unpack("iII", raw)
    if pid != _integer(peer["pid"]) or uid != _integer(peer["uid"], 0):
        raise ValueError("unexpected allocator credentials")
    with open(f"/proc/{pid}/stat", "rb") as stat:
        ticks = int(stat.read(4096).rsplit(b")", 1)[1].split()[19])
    with open("/proc/sys/kernel/random/boot_id", "rt", encoding="ascii") as boot:
        if (ticks * 1_000_000_000 // os.sysconf("SC_CLK_TCK") != _integer(peer["process_generation"])
                or boot.read(65).strip() != policy["host_boot_id"]):
            raise ValueError("stale allocator process")


def _read(connection, size, deadline):
    result = bytearray()
    while len(result) != size:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("allocator journal timeout")
        connection.settimeout(remaining)
        chunk = connection.recv(min(size - len(result), 65536))
        if not chunk:
            raise ValueError("incomplete allocator response")
        result.extend(chunk)
    return bytes(result)


def fetch_inventory(policy):
    """Fetch one sealed journal. The server must independently account for every owner and transition."""
    path = policy["allocator_peer"]["socket"]
    if not isinstance(path, str) or not os.path.isabs(path) or "\x00" in path:
        raise ValueError("invalid allocator path")
    request = {k: policy[k] for k in ("tenant", "host_id", "host_boot_id", "job_id", "sharing", "device",
                                       "physical_device", "inventory_epoch", "begin_ns", "end_ns")}
    nonce = secrets.token_hex(24)
    payload = json.dumps(dict(request, version=2, operation="read_owner_journal", nonce=nonce),
                         allow_nan=False, separators=(",", ":")).encode()
    if len(payload) > 65536:
        raise ValueError("oversized allocator request")
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as connection:
        deadline = time.monotonic() + 2
        connection.settimeout(2)
        connection.connect(path)
        _verify_peer(connection, policy)
        connection.sendall(struct.pack("!I", len(payload)) + payload)
        size, = struct.unpack("!I", _read(connection, 4, deadline))
        reply = json.loads(_read(connection, _integer(size, 1, 8 << 20), deadline))
    if reply["nonce"] != nonce or reply["inventory"]["version"] != 2:
        raise ValueError("allocator journal request mismatch")
    return reply["inventory"]
