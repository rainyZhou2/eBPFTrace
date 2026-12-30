# SPDX-License-Identifier: Apache-2.0
"""Scoped protocol for already-authorized recording tasks."""

from contextlib import contextmanager
import os
from pathlib import Path
import re
import socket
import stat
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "diagnosis"))
from assurance import digest, encoded, identity, number, parse, require, sha
from scheduler_tls import Endpoints, timeout

PHASES = ("Prepare", "Arm", "Capture", "Seal", "Collect", "Close")
MAX_FRAME = 65536
HEADERS = (
    "schema",
    "run_id",
    "attempt_id",
    "allocation_id",
    "job_id",
    "tenant",
    "expires_ns",
    "config_digest",
    "max_capture_bytes",
    "max_clock_error_ns",
)
GROUP_FIELDS = {"group_uuid", "membership_epoch"}
DEVICE_FIELDS = {"device", "generation", "authorization_ref"}


def validate(plan, duration):
    membership = set(plan) & GROUP_FIELDS
    require(
        set(plan) == {*HEADERS, "nodes", *membership}
        and (not membership or membership == GROUP_FIELDS)
        and plan["schema"] == "etrace.cluster/v1",
        "unsupported cluster plan",
    )
    if membership:
        identity(plan, "group_uuid")
        number(plan["membership_epoch"], "membership epoch", 1, (1 << 64) - 1)
    identity(plan, "run_id", "attempt_id", "allocation_id", "tenant")
    require(re.fullmatch("[A-Za-z0-9][A-Za-z0-9_.-]{0,126}", plan["job_id"]), "invalid job")
    sha(plan["config_digest"])
    number(plan["max_capture_bytes"], "capture budget", 1, 4 << 30)
    number(plan["max_clock_error_ns"], "clock error")
    number(duration, "duration", 1, 3600)
    number(plan["expires_ns"], "expiry", time.time_ns() + (duration + 5) * 10**9)
    hosts = plan["nodes"]
    require(isinstance(hosts, list) and 0 < len(hosts) <= 1024, "invalid node count")
    ranks, nodes, boots, processes, names = set(), {}, {}, set(), {}
    devices = set()
    for item in hosts:
        require(
            set(item) - {"host_id", "sdk", *DEVICE_FIELDS}
            == {"node_uid", "boot_id", "host_tgid", "process_birth", "rank"},
            "unknown node field",
        )
        require(type(item.get("sdk", False)) is bool, "invalid SDK setting")
        if DEVICE_FIELDS.intersection(item):
            require(membership and DEVICE_FIELDS.issubset(item), "incomplete GPU authority")
            device, _ = identity(item, "device", "authorization_ref")
            number(item["generation"], "device generation", 1, (1 << 64) - 1)
            require(device not in devices, "device requires exclusive ownership")
            devices.add(device)
        if "host_id" in item:
            identity(item, "host_id")
        node, boot = identity(item, "node_uid", "boot_id")
        rank = number(item["rank"], "rank", 0, len(hosts) - 1)
        name = item.get("host_id", node)
        require(
            nodes.setdefault(node, (boot, name)) == (boot, name)
            and boots.setdefault(boot, node) == node
            and names.setdefault(name, node) == node,
            "host identity conflict",
        )
        pid = number(item["host_tgid"], "pid", 1, (1 << 31) - 1)
        number(item["process_birth"], "process birth", 1)
        require(rank not in ranks and (node, pid) not in processes, "duplicate process or rank")
        processes.add((node, pid))
        ranks.add(rank)


def slot(plan, target):
    node = target["node_uid"]
    if sum(row["node_uid"] == node for row in plan["nodes"]) == 1:
        return node
    return f"{node}/rank-{target['rank']}"


def endpoint(root, node):
    return root / (digest(node.encode())[:32] + ".sock")


def private_socket(path):
    info = path.lstat()
    require(
        stat.S_ISSOCK(info.st_mode) and info.st_uid == os.getuid() and not info.st_mode & 0o077,
        "scheduler endpoint is not private",
    )


@contextmanager
def connection(root, allocation, deadline):
    if isinstance(root, Endpoints):
        with root.connect(allocation, deadline) as client:
            yield client
        return
    path = endpoint(root, allocation)
    private_socket(path)
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
        client.settimeout(timeout(deadline))
        client.connect(str(path))
        yield client


def receive(connection, deadline):
    raw = bytearray()
    while len(raw) <= MAX_FRAME:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("response deadline")
        connection.settimeout(remaining)
        chunk = connection.recv(8192)
        require(chunk, "incomplete scheduler frame")
        raw.extend(chunk)
        if b"\n" in chunk:
            require(
                len(raw) <= MAX_FRAME and raw.count(b"\n") == 1 and raw.endswith(b"\n"),
                "invalid scheduler frame",
            )
            return parse(raw)
    raise ValueError("scheduler frame too large")


def request_for(plan, target, duration, phase, plan_digest, **fields):
    request = {field: plan[field] for field in HEADERS}
    if "group_uuid" in plan:
        request.update(group_uuid=plan["group_uuid"], membership_epoch=plan["membership_epoch"])
    request.update(target=target, duration_s=duration, phase=phase, plan_digest=plan_digest, **fields)
    request["request_id"] = digest(encoded(request))
    return request


def exchange(root, request, deadline, allocation=None):
    node, phase = request["target"]["node_uid"], request["phase"]
    with connection(root, allocation or node, deadline) as client:
        client.settimeout(timeout(deadline))
        client.sendall(encoded(request))
        row = receive(client, deadline)
    require(
        row["request_id"] == request["request_id"]
        and row["phase"] == phase
        and row["accepted"] is True
        and row["node_uid"] == node
        and row["plan_digest"] == request["plan_digest"],
        "invalid scheduler receipt",
    )
    if phase == "Prepare":
        require(
            row["boot_id"] == request["target"]["boot_id"]
            and row["permitted"] is True
            and row["probes"] is True,
            "node not ready",
        )
        number(row["clock_error_ns"], "clock", 0, request["max_clock_error_ns"])
        number(row["free_bytes"], "free space", request["max_capture_bytes"])
    if phase == "Arm":
        require(row["reserved"] is True and row["expires_ns"] == request["expires_ns"], "lease mismatch")
    if phase == "Capture":
        require(row["started"] is True, "capture not active")
    if phase in ("Seal", "Collect"):
        sha(row["bundle_digest"])
        number(row["size_bytes"], "bundle size", 1, request["max_capture_bytes"])
        require(row["verified"] is True, "unverified bundle")
    if phase == "Close":
        require(row["restored"] is True and row["remaining_processes"] == 0, "unverified recovery")
    return row


def inventory(plan):
    members = sorted(plan["nodes"], key=lambda node: node["rank"])
    inputs = []
    for row in members:
        entry = dict(
            host_id=row.get("host_id", row["node_uid"]),
            rank=row["rank"],
            boot_id=row["boot_id"],
            process_generation=str(row["process_birth"]),
            file=f"rank-{row['rank']}.etrace",
        )
        if "device" in row:
            entry.update(
                device=row["device"],
                generation=str(row["generation"]),
                authorization_ref=row["authorization_ref"],
            )
        inputs.append(entry)
    return dict(
        schema="etrace.run/v1",
        tenant=plan["tenant"],
        job_id=plan["job_id"],
        run_id=plan["run_id"],
        group_uuid=plan.get("group_uuid", plan["attempt_id"]),
        membership_epoch=str(plan.get("membership_epoch", 1)),
        expected_ranks=[item["rank"] for item in members],
        inputs=inputs,
    )
