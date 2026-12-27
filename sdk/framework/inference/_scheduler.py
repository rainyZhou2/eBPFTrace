# SPDX-License-Identifier: Apache-2.0
"""Read only host scheduler membership and counts. Never retain runtime objects."""

from dataclasses import dataclass

from etrace_flight_recorder import _number

SCHEDULERS = {("sglang", "0.5.6"): "ScheduleBatch", ("vllm", "0.11.0"): "SchedulerOutput"}


@dataclass(frozen=True)
class ScheduledBatch:
    members: tuple
    participation: tuple
    phase: str
    begin_ns: int
    batch_id: str
    generation: int


def membership(engine, native, handles, phase):
    try:
        if engine == "sglang":
            requests = native.reqs
            detected = {"EXTEND": "PREFILL", "DECODE": "DECODE", "MIXED": "MIXED"}[native.forward_mode.name]
            if phase is not None and phase != detected:
                raise ValueError("scheduler phase conflict")
            if not isinstance(requests, list) or not 1 <= len(requests) <= 256:
                raise ValueError("invalid ScheduleBatch size")
            ids = tuple(request.rid for request in requests)
            phase = detected
        else:
            # vLLM schedules both cached and new requests in a single iteration.
            counts = native.num_scheduled_tokens
            if phase not in ("PREFILL", "DECODE", "MIXED") or not isinstance(counts, dict) or not 1 <= len(counts) <= 256:
                raise ValueError("SchedulerOutput requires explicit phase and membership")
            if sum(_number(n, 32, 1) for n in counts.values()) != _number(native.total_num_scheduled_tokens):
                raise ValueError("inconsistent scheduled token total")
            ids = tuple(counts)
        if any(not isinstance(rid, str) or not 1 <= len(rid) <= 256 for rid in ids):
            raise ValueError("invalid scheduler identity")
        members = tuple(handles[rid] for rid in ids)
        if len(set(members)) != len(ids):
            raise ValueError("duplicate scheduler member")
        return phase, members
    except (KeyError, TypeError, AttributeError):
        raise ValueError("missing scheduler evidence") from None
