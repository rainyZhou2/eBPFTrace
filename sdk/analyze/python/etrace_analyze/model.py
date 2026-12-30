# SPDX-License-Identifier: Apache-2.0
"""Versioned request and lossless result views."""

from dataclasses import dataclass
from enum import IntEnum
import json
from typing import Optional


class Code(IntEnum):
    INVALID = 1
    UNSUPPORTED = 2
    LIMIT = 3
    CANCELLED = 4
    DEADLINE = 5
    IO = 6
    INTERNAL = 7
    BUSY = 8
    DENIED = 9


class AnalysisError(RuntimeError):
    def __init__(self, code):
        self.code = Code(code)
        super().__init__("etrace analysis " + self.code.name)


def checked_int(value, maximum, minimum=1):
    if type(value) is not int or not minimum <= value <= maximum:
        raise ValueError("integer outside supported range")
    return value


def parse_u64(value):
    if not isinstance(value, str) or not 0 < len(value) <= 20 or not value.isascii() or not value.isdecimal():
        raise ValueError("unsigned decimal string expected")
    return checked_int(int(value), (1 << 64) - 1, 0)


def request(mode, input_kind, timeout_ms, window, target):
    if mode not in ("exact", "derive") or input_kind not in ("archive", "window_pb", "impact_pb"):
        raise ValueError("unsupported mode or input kind")
    if input_kind != "archive" and (mode != "exact" or window is not None):
        raise ValueError("window selection and derivation require an archive")
    options = dict(
        schema="etrace.analyze/v1",
        mode=mode,
        input_kind=input_kind,
        timeout_ms=checked_int(timeout_ms, 300000),
        format="json",
    )
    if window is not None:
        if mode != "exact":
            raise ValueError("derived requests cannot select a sealed window")
        options["window"] = checked_int(window, 65535, 0)
    if target is not None:
        if mode != "derive" or not isinstance(target, dict) or set(target) != {"source_instance", "sequence"}:
            raise ValueError("explicit derivation requires an EventId")
        source = target["source_instance"]
        if (
            not isinstance(source, str)
            or not 0 < len(source.encode()) <= 256
            or not parse_u64(target["sequence"])
        ):
            raise ValueError("invalid EventId")
        options["target"] = target
    return json.dumps(options, allow_nan=False, separators=(",", ":")).encode()


@dataclass(frozen=True)
class Claim:
    grade: Optional[str]
    evidence_refs: tuple
    raw: dict


@dataclass(frozen=True)
class Report:
    status: str
    provenance_verified: bool
    missing_evidence: tuple
    claims: tuple
    metrics: dict
    raw: dict


def decode(data):
    row = json.loads(data.decode("utf-8"))
    if not isinstance(row, dict) or row.get("schema") != "etrace.result/v1":
        raise AnalysisError(Code.UNSUPPORTED)
    if not isinstance(row.get("status"), str) or not row["status"] or not isinstance(row.get("metrics"), dict):
        raise AnalysisError(Code.INVALID)
    if not isinstance(row.get("claims"), list) or not isinstance(row.get("missing_evidence"), list):
        raise AnalysisError(Code.INVALID)
    metrics = {key: None if value is None else parse_u64(value) for key, value in row["metrics"].items()}
    claims = tuple(Claim(c.get("grade"), tuple(c.get("evidence_refs", [])), c) for c in row["claims"])
    return Report(
        row["status"],
        row.get("provenance_verified") is True,
        tuple(row["missing_evidence"]),
        claims,
        metrics,
        row,
    )
