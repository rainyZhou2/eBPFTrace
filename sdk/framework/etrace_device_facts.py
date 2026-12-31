# SPDX-License-Identifier: Apache-2.0
"""Identity and time contracts for CUDA coverage evidence."""

from typing import Any


def _integer(value: Any, bits: int = 64, minimum: int = 0) -> int:
    if isinstance(value, str) and value.isascii() and value.isdecimal() and len(value) <= 20:
        value = int(value)
    if type(value) is not int or not minimum <= value < 1 << bits:
        raise ValueError("invalid unsigned field")
    return value


def _gpu(identity, host_id):
    if (identity.get("kind") not in ("gpu", "gpu_partition") or not identity.get("opaque_id")
            or identity.get("scope") != host_id or identity.get("partial", False)):
        raise ValueError("unstable device")
    return dict(kind=identity["kind"], opaque_id=identity["opaque_id"], scope=host_id,
                generation=_integer(identity["generation"], minimum=1), partial=False)


def _id(event):
    instance = event["id"]["source_instance"]
    if not isinstance(instance, str) or not 0 < len(instance.encode()) <= 256:
        raise ValueError("invalid source")
    return dict(source_instance=instance, sequence=_integer(event["id"]["sequence"], minimum=1))


def _bounds(event):
    stamp = event["stamp"]
    at, error = _integer(stamp["normalized_ns"], 63), _integer(stamp["uncertainty_ns"], 63)
    if not stamp["domain"] or not _integer(stamp["calibration_epoch"]) or at + error >= 1 << 63:
        raise ValueError("unbounded clock")
    return at - error, at + error


def _collective_key(event):
    c = event["collective"]
    if not c["group_uuid"] or not c["sequence_namespace"]:
        raise ValueError("unscoped collective")
    return (event["provider"], c["group_uuid"], _integer(c["membership_epoch"], minimum=1),
            c["sequence_namespace"], _integer(c.get("sequence", 0)), _integer(c.get("attempt", 0), 32))


def _event_key(ref):
    event_id = _id({"id": ref})
    return event_id["source_instance"], event_id["sequence"]


def _receipt_time(stamp):
    _bounds({"stamp": stamp})
    ns = _integer(stamp["raw_ns"], 63, 1)
    if stamp["domain"] != "unix" or ns != _integer(stamp["normalized_ns"]):
        raise ValueError("unmapped receipt clock")
    return ns
