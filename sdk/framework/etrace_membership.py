# SPDX-License-Identifier: Apache-2.0
"""Prepare compact, rank-specific registrations from an authoritative rendezvous snapshot."""

import argparse
import base64
import hashlib
import json
import os
from pathlib import Path
import struct

from etrace_capabilities import read_document

MAX_RANKS = 50000
MAX_FILE = 32 << 20


def _number(value, bits=64):
    if isinstance(value, str) and value.isascii() and value.isdecimal() and len(value) <= 20:
        value = int(value)
    if type(value) is not int or not 0 <= value < 1 << bits:
        raise ValueError("invalid registration number")
    return value


def _varint(n):
    data = bytearray()
    while n >= 128:
        data.append(128 | (n & 127))
        n >>= 7
    data.append(n)
    return bytes(data)


def _field(field, value):
    if not value:
        return b""
    if isinstance(value, int):
        return _varint(field << 3) + _varint(value)
    if isinstance(value, str):
        value = value.encode()
    return _varint((field << 3) | 2) + _varint(len(value)) + value


def _identity_bytes(identity, kinds):
    kind = identity["kind"]
    opaque = base64.b64decode(identity["opaque_id"], validate=True)
    generation = _number(identity["generation"])
    scope = identity["scope"]
    if (kind not in kinds or identity.get("partial", False) is not False or not generation
            or not 0 < len(opaque) <= 256 or not isinstance(scope, str) or not 0 < len(scope.encode()) <= 256
            or set(identity) - {"kind", "opaque_id", "generation", "scope", "partial"}):
        raise ValueError("unstable rank identity")
    return _field(1, kind) + _field(2, opaque) + _field(3, generation) + _field(4, scope)


def _binding_bytes(row):
    if set(row) != {"local_rank", "global_rank", "process", "device", "valid_from_ns", "valid_until_ns"}:
        raise ValueError("incomplete binding")
    start, stop = _number(row["valid_from_ns"], 63), _number(row["valid_until_ns"], 63)
    if start >= stop or row["process"]["scope"] != row["device"]["scope"]:
        raise ValueError("invalid rank lifetime or host")
    # RankBinding uses sint64 (zigzag) for the two non-negative Unix epoch bounds.
    return (_field(1, _number(row["global_rank"], 32)) + _field(2, _number(row["local_rank"], 32))
            + _field(3, _identity_bytes(row["process"], ("process",)))
            + _field(4, _identity_bytes(row["device"], ("gpu", "gpu_partition")))
            + _field(5, 2 * start) + _field(6, 2 * stop))


def rank_digest(ranks):
    return hashlib.sha256(struct.pack(f">{len(ranks)}I", *ranks)).hexdigest()


def registrations(group_uuid, epoch, rank_space, mappings):
    """Yield one registration per local rank. Only rank zero owns the payload chunks."""
    if (not isinstance(group_uuid, str) or not 0 < len(group_uuid.encode()) <= 128 or not _number(epoch)
            or rank_space not in ("RANK_GLOBAL", "RANK_LOCAL") or not isinstance(mappings, list)
            or not 1 <= len(mappings) <= MAX_RANKS):
        raise ValueError("invalid membership header")
    ordered = sorted(mappings, key=lambda r: _number(r["local_rank"], 32))
    space = 1 if rank_space == "RANK_GLOBAL" else 2
    # Canonical GroupMembership excludes chunk metadata and digest. No runtime protobuf dependency.
    digest = hashlib.sha256(_field(1, group_uuid) + _field(2, _number(epoch))
                            + _field(3, space) + _field(4, len(ordered)))
    ranks, chunks, current, size = [], [], [], 0
    for i, row in enumerate(ordered):
        if row["local_rank"] != i or type(row["global_rank"]) is not int:
            raise ValueError("rank order mismatch")
        ranks.append(row["global_rank"])
        digest.update(_field(7, _binding_bytes(row)))
        length = len(json.dumps(row, separators=(",", ":")).encode()) + 1
        # Leave room for an escaped host/job, timestamps, source ID and membership header.
        if length > 58000:
            raise ValueError("oversized mapping")
        if len(current) == 256 or size + length > 58000:
            chunks.append(current)
            current, size = [], 0
        current.append(row)
        size += length
    chunks.append(current)
    if len(set(ranks)) != len(ordered):
        raise ValueError("duplicate global rank")
    header = dict(group_uuid=group_uuid, epoch=_number(epoch), rank_space=rank_space, count=len(ordered),
                  digest=base64.b64encode(digest.hexdigest().encode()).decode(), rank_digest=rank_digest(ranks))
    for i, row in enumerate(ordered):
        yield dict(**header, binding=row, **({"chunks": chunks} if i == 0 else {}))


def load_groups(job):
    path = os.environ.get("ETRACE_MEMBERSHIP_FILE")
    if not path:
        return {}
    doc = read_document(path, MAX_FILE)
    groups = doc["groups"]
    if doc["job_id"] != job or not isinstance(groups, list) or not 1 <= len(groups) <= 128:
        raise ValueError("invalid membership registry")
    result = {}
    for group in groups:
        key = group["group_uuid"], _number(group["epoch"]), group["rank_space"]
        if key in result or not 1 <= _number(group["count"]) <= MAX_RANKS:
            raise ValueError("conflicting membership registration")
        _binding_bytes(group["binding"])
        if group["binding"]["local_rank"] == 0:
            rows = [r for chunk in group["chunks"] for r in chunk]
            if next(registrations(*key, rows)) != group:
                raise ValueError("inconsistent membership registration")
        elif "chunks" in group:
            raise ValueError("duplicate membership publisher")
        result[key] = group
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", required=True)
    parser.add_argument("--directory", required=True)
    args = parser.parse_args()
    doc = read_document(args.input, MAX_FILE)
    root = Path(args.directory)
    root.mkdir(mode=0o700, exist_ok=False)
    for rank, group in enumerate(registrations(doc["group_uuid"], doc["epoch"], doc["rank_space"], doc["mappings"])):
        data = json.dumps(dict(job_id=doc["job_id"], groups=[group]), separators=(",", ":")).encode()
        if len(data) > MAX_FILE:
            raise ValueError("oversized membership registration")
        with (root / f"{rank}.json").open("xb") as out:
            out.write(data)


if __name__ == "__main__":
    main()
