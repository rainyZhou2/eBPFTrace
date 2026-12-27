# SPDX-License-Identifier: Apache-2.0
"""Trusted GPU collective stall coverage synthesizer and publisher.

Computes conservative DeviceStall evidence for victim GPUs waiting on collective
propagation links after checking complete device activity coverage (zero provider
gaps and zero overlapping non-collective GPU compute/copy intervals).
"""

from __future__ import annotations

import argparse
import errno
import json
import os
import secrets
import socket
import time
from typing import Any

_NON_WORK_ACTIVITY_KINDS = frozenset({
    "cuda_nccl_kernel",
    "cuda_api",
    "cuda_sync",
})


def _normalize_identity(identity: dict[str, Any]) -> dict[str, Any]:
    return {
        "kind": str(identity["kind"]),
        "opaque_id": str(identity["opaque_id"]),
        "scope": str(identity["scope"]),
        "generation": int(identity["generation"]),
        "partial": bool(identity.get("partial", False)),
    }


def _normalize_event_id(ev_id: dict[str, Any]) -> dict[str, Any]:
    return {
        "source_instance": str(ev_id["source_instance"]),
        "sequence": int(ev_id["sequence"]),
    }
def _is_stable_gpu(identity: dict[str, Any] | None, host_id: str) -> bool:
    if not isinstance(identity, dict):
        return False
    return (
        identity.get("kind") in ("gpu", "gpu_partition")
        and bool(identity.get("opaque_id"))
        and identity.get("scope") == host_id
        and int(identity.get("generation", 0)) > 0
        and not bool(identity.get("partial", False))
    )


def _stamp_bounds(stamp: dict[str, Any]) -> tuple[int, int, int] | None:
    if not isinstance(stamp, dict):
        return None
    norm = stamp.get("normalized_ns", stamp.get("raw_ns"))
    raw = stamp.get("raw_ns", norm)
    unc = stamp.get("uncertainty_ns", 0)
    if norm is None or raw is None:
        return None
    n = int(norm)
    u = int(unc)
    return int(raw), n - u, n + u


def _merge_intervals(intervals: list[tuple[int, int]]) -> list[tuple[int, int]]:
    if not intervals:
        return []
    ordered = sorted(intervals)
    merged = [ordered[0]]
    for lo, hi in ordered[1:]:
        prev_lo, prev_hi = merged[-1]
        if lo <= prev_hi:
            merged[-1] = (prev_lo, max(prev_hi, hi))
        else:
            merged.append((lo, hi))
    return merged


def _clip_out_work(
    lo: int, hi: int, busy: list[tuple[int, int]], uncertainty_ns: int
) -> tuple[int, int] | None:
    if hi <= lo:
        return None
    best: tuple[int, int] | None = None
    cursor = lo
    for w_lo, w_hi in busy:
        if w_hi <= cursor - uncertainty_ns:
            continue
        if w_lo >= hi + uncertainty_ns:
            break
        seg_hi = w_lo - uncertainty_ns - 1
        if seg_hi > cursor:
            if best is None or (seg_hi - cursor) > (best[1] - best[0]):
                best = (cursor, seg_hi)
        cursor = max(cursor, w_hi + uncertainty_ns + 1)
        if cursor >= hi:
            break
    if hi > cursor:
        if best is None or (hi - cursor) > (best[1] - best[0]):
            best = (cursor, hi)
    return best


def compute_verified_device_stalls(
    events: list[dict[str, Any]],
    host_id: str,
    job_id: str,
    *,
    source_instance: str | None = None,
    uncertainty_ns: int = 0,
    physical_devices: dict[str, dict[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    """Synthesize verified etrace-device-coverage DeviceStall facts for `host_id`."""
    if not host_id or not job_id or uncertainty_ns < 0:
        return []

    for ev in events:
        if ev.get("job_id") and ev.get("job_id") != job_id:
            continue
        if "gap" in ev:
            return []

    busy_by_gpu: dict[str, list[tuple[int, int]]] = {}
    collectives: dict[tuple[str, int, str, int], list[dict[str, Any]]] = {}

    for ev in events:
        if ev.get("job_id") != job_id:
            continue
        ev_host = ev.get("host_id", "")
        act = ev.get("activity")
        if isinstance(act, dict) and ev_host == host_id:
            kind = str(act.get("activity_kind", ""))
            if kind not in _NON_WORK_ACTIVITY_KINDS:
                s_b = _stamp_bounds(ev.get("stamp", {}))
                e_b = _stamp_bounds(act.get("end", {}))
                for res in ev.get("resources", []):
                    if _is_stable_gpu(res, host_id):
                        if kind.endswith("_error"):
                            return []
                        gpu_key = str(res["opaque_id"])
                        if s_b is None or e_b is None or e_b[0] < s_b[0] or s_b[1] > e_b[2]:
                            return []
                        busy_by_gpu.setdefault(gpu_key, []).append((s_b[1], e_b[2]))
        coll = ev.get("collective")
        if isinstance(coll, dict):
            ckey = (
                str(coll.get("group_uuid", "")),
                int(coll.get("membership_epoch", 0)),
                str(coll.get("sequence_namespace", "")),
                int(coll.get("sequence", 0)),
            )
            if ckey[0] and ckey[1] > 0 and ckey[2]:
                collectives.setdefault(ckey, []).append(ev)

    merged_busy = {k: _merge_intervals(v) for k, v in busy_by_gpu.items()}
    instance = source_instance or secrets.token_hex(16)
    seq = 0
    out: list[dict[str, Any]] = []

    for ckey in sorted(collectives.keys()):
        group_events = collectives[ckey]
        ready_by_rank: dict[int, dict[str, Any]] = {}
        local_ready_by_rank: dict[int, dict[str, Any]] = {}
        local_blocked: list[dict[str, Any]] = []

        for ev in group_events:
            coll = ev["collective"]
            phase = coll.get("phase", "HOST_ARRIVAL")
            rank = int(coll.get("rank", 0))
            if rank < 0:
                continue
            if phase in ("DEVICE_READY", 2):
                ready_by_rank[rank] = ev
                if ev.get("host_id") == host_id:
                    local_ready_by_rank[rank] = ev
            elif phase in ("TRANSFER", "DEVICE_COMPLETE", 3, 4) and ev.get("host_id") == host_id:
                local_blocked.append(ev)

        for blocked in local_blocked:
            b_coll = blocked["collective"]
            b_rank = int(b_coll.get("rank", 0))
            dev = b_coll.get("device")
            if not _is_stable_gpu(dev, host_id):
                continue
            phys = dev
            if dev["kind"] == "gpu_partition":
                if not physical_devices or dev["opaque_id"] not in physical_devices:
                    continue
                phys = physical_devices[dev["opaque_id"]]
                if not _is_stable_gpu(phys, host_id) or phys.get("kind") != "gpu":
                    continue

            local_rdy = local_ready_by_rank.get(b_rank)
            if local_rdy is None:
                continue
            rdy_b = _stamp_bounds(local_rdy.get("stamp", {}))
            blk_b = _stamp_bounds(blocked.get("stamp", {}))
            if rdy_b is None or blk_b is None:
                continue

            # Ensure stall outer interval [start - u, end + u] stays strictly inside
            # [local_ready.latest, blocked.earliest].
            cand_lo = rdy_b[2] + uncertainty_ns
            cand_hi = blk_b[1] - uncertainty_ns
            busy = list(merged_busy.get(str(dev["opaque_id"]), []))
            if phys["opaque_id"] != dev["opaque_id"]:
                busy = _merge_intervals(busy + merged_busy.get(str(phys["opaque_id"]), []))
            clipped = _clip_out_work(cand_lo, cand_hi, busy, uncertainty_ns)
            if clipped is None or clipped[1] <= clipped[0]:
                continue
            idle_lo, idle_hi = clipped

            b_phase = b_coll.get("phase", "HOST_ARRIVAL")
            transfer_tokens = {
                (r.get("opaque_id"), int(r.get("generation", 0)), r.get("scope"))
                for r in blocked.get("resources", [])
                if isinstance(r, dict) and r.get("kind") == "collective_transfer"
            }

            norm_dev = _normalize_identity(dev)
            norm_phys = _normalize_identity(phys)
            norm_blocked_id = _normalize_event_id(blocked["id"])

            for peer_rank, upstream in sorted(ready_by_rank.items()):
                if peer_rank == b_rank:
                    continue
                if b_phase in ("TRANSFER", 3):
                    u_tokens = {
                        (r.get("opaque_id"), int(r.get("generation", 0)), r.get("scope"))
                        for r in upstream.get("resources", [])
                        if isinstance(r, dict) and r.get("kind") == "collective_transfer"
                    }
                    if not (transfer_tokens & u_tokens):
                        continue
                if upstream.get("host_id") == host_id:
                    u_dev = upstream.get("collective", {}).get("device")
                    if not _is_stable_gpu(u_dev, host_id):
                        continue
                    if u_dev["opaque_id"] in (dev["opaque_id"], phys["opaque_id"]):
                        continue

                seq += 1
                out.append({
                    "schema_version": 1,
                    "provider": "etrace-device-coverage",
                    "host_id": host_id,
                    "job_id": job_id,
                    "id": {"source_instance": instance, "sequence": seq},
                    "stamp": {
                        "domain": "unix",
                        "raw_ns": idle_lo,
                        "normalized_ns": idle_lo,
                        "uncertainty_ns": uncertainty_ns,
                        "calibration_epoch": 1,
                    },
                    "resources": [norm_dev],
                    "device_stall": {
                        "device": norm_dev,
                        "physical_device": norm_phys,
                        "upstream_phase": _normalize_event_id(upstream["id"]),
                        "blocked_phase": norm_blocked_id,
                        "end": {
                            "domain": "unix",
                            "raw_ns": idle_hi,
                            "normalized_ns": idle_hi,
                            "uncertainty_ns": uncertainty_ns,
                            "calibration_epoch": 1,
                        },
                        "activity_coverage_complete": True,
                    },
                })
    return out


class TrustedStallPublisher:
    """Datagram publisher for the agent's privileged `trusted_stall_socket`."""

    def __init__(self, socket_path: str) -> None:
        if not socket_path or not socket_path.startswith("/"):
            raise ValueError("trusted_stall_socket must be an absolute path")
        self._path = socket_path
        self._sock = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
        try:
            self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 4 * 1024 * 1024)
        except OSError:
            pass

    def close(self) -> None:
        self._sock.close()

    def __enter__(self) -> TrustedStallPublisher:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def publish(self, stalls: list[dict[str, Any]]) -> int:
        sent = 0
        for ev in stalls:
            payload = json.dumps(ev, separators=(",", ":")).encode("utf-8")
            if len(payload) > 65536:
                raise ValueError("DeviceStall datagram exceeds 65536 bytes")
            for attempt in range(33):
                try:
                    self._sock.sendto(payload, self._path)
                    sent += 1
                    break
                except OSError as exc:
                    if exc.errno in (errno.EAGAIN, errno.EWOULDBLOCK, errno.ENOBUFS) and attempt < 32:
                        time.sleep(0.0002)
                        continue
                    raise
        return sent


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Publish verified eTrace DeviceStall facts")
    parser.add_argument("--input", required=True, help="JSON/JSONL file of captured window events")
    parser.add_argument("--socket", required=True, help="Agent trusted_stall_socket path")
    parser.add_argument("--host-id", default=os.environ.get("ETRACE_HOST_ID", ""))
    parser.add_argument("--job-id", default=os.environ.get("ETRACE_JOB_ID", ""))
    parser.add_argument("--uncertainty-ns", type=int, default=int(os.environ.get("ETRACE_CLOCK_ERROR_NS", "0")))
    args = parser.parse_args(argv)

    with open(args.input, "r", encoding="utf-8") as fh:
        raw = fh.read().strip()
    if not raw:
        return 0
    if raw.startswith("["):
        events = json.loads(raw)
    else:
        events = [json.loads(line) for line in raw.splitlines() if line.strip()]

    stalls = compute_verified_device_stalls(
        events, args.host_id, args.job_id, uncertainty_ns=args.uncertainty_ns
    )
    with TrustedStallPublisher(args.socket) as pub:
        pub.publish(stalls)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
