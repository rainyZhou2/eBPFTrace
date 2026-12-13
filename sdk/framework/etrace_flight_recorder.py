"""PyTorch ProcessGroup / Flight Recorder adapter for eTrace collective facts."""

from dataclasses import dataclass
from typing import Any, Dict, List, Optional


@dataclass(frozen=True)
class CollectiveKey:
    job_attempt: str
    group_uuid: str
    membership_epoch: int
    sequence_namespace: str
    sequence: int


def translate_flight_recorder_entry(
    entry: Dict[str, Any],
    *,
    job_id: str,
    host_id: str,
    job_attempt: str,
    membership_epoch: int,
    sequence_namespace: str = "torch_pg",
) -> Optional[Dict[str, Any]]:
    """Translates a PyTorch Flight Recorder record into a CollectiveActivity fact dict."""
    group_uuid = entry.get("process_group", {}).get("group_uid") or entry.get("group_name")
    if not group_uuid or "seq_id" not in entry or "rank" not in entry:
        return None

    state = str(entry.get("state", "")).lower()
    phase = "HOST_ARRIVAL"
    if state in ("scheduled", "enqueued"):
        phase = "ENQUEUED"
    elif state in ("started", "active"):
        phase = "TRANSFER"
    elif state in ("completed", "retired"):
        phase = "DEVICE_COMPLETE"

    return {
        "job_id": job_id,
        "host_id": host_id,
        "provider": "etrace-pytorch-fr",
        "collective": {
            "group_uuid": str(group_uuid),
            "membership_epoch": int(membership_epoch),
            "sequence_namespace": sequence_namespace,
            "sequence": int(entry["seq_id"]),
            "rank": int(entry["rank"]),
            "phase": phase,
            "bytes": int(entry.get("input_sizes_bytes", 0)),
            "members": [int(m) for m in entry.get("members", [])],
            "operation": {
                "name": str(entry.get("profiling_name", "unknown")),
                "count": int(entry.get("numel", 0)),
                "dtype": str(entry.get("dtype", "unknown")),
            },
            "job_attempt": job_attempt,
        },
    }


def translate_dump(
    entries: List[Dict[str, Any]],
    *,
    job_id: str,
    host_id: str,
    job_attempt: str,
    membership_epoch: int,
) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    for entry in entries:
        fact = translate_flight_recorder_entry(
            entry,
            job_id=job_id,
            host_id=host_id,
            job_attempt=job_attempt,
            membership_epoch=membership_epoch,
        )
        if fact is not None:
            out.append(fact)
    return out
