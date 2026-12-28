# SPDX-License-Identifier: Apache-2.0
"""Per-request cache evidence. Parallel transfer and recompute may both finish."""

from dataclasses import dataclass, replace
from typing import Optional

from etrace_flight_recorder import _number
from ._publisher import label


@dataclass(frozen=True)
class CacheBlock:
    model_id: str
    model_version: str
    cache_namespace: str
    shard: int
    block_id: str
    generation: int
    reuse_token: str

    def __post_init__(self):
        for value in (self.model_id, self.model_version, self.cache_namespace, self.block_id, self.reuse_token):
            label(value)
        _number(self.shard, 32)
        _number(self.generation, minimum=1)


@dataclass(frozen=True)
class CacheEvidence:
    transfer: Optional[tuple] = None
    started: Optional[int] = None
    received: Optional[int] = None
    available: Optional[int] = None
    recomputed: Optional[int] = None
    verified: Optional[int] = None
    consumed: Optional[int] = None
    evicted: bool = False

    def transition(self, phase, begin, end, transfer, winner, successful):
        if self.evicted:
            raise ValueError("retired cache block generation")
        if (phase == "KV_CONSUME") != bool(winner):
            raise ValueError("only actual consumption can select a KV winner")
        if transfer and self.transfer and self.transfer != transfer:
            raise ValueError("conflicting cache transfer")
        if phase == "KV_TRANSFER_START":
            if self.started is not None:
                raise ValueError("duplicate transfer start")
            return replace(self, transfer=transfer, started=end) if successful else self
        if phase == "KV_TRANSFER_END":
            remote = transfer and len(transfer) == 4
            if (not remote and (self.started is None or self.started > begin)) or self.received is not None:
                raise ValueError("missing or conflicting transfer start")
            return replace(self, transfer=transfer, received=end) if successful else self
        if phase == "KV_AVAILABLE":
            if self.received is None or self.received > begin or self.available is not None:
                raise ValueError("missing or conflicting transfer completion")
            return replace(self, available=end) if successful else self
        if phase == "KV_RECOMPUTE" and successful:
            return replace(self, recomputed=end)
        if phase == "KV_VERIFIED_HIT" and successful:
            return replace(self, verified=end)
        if phase == "KV_CONSUME":
            ready = {"TRANSFER": self.available, "RECOMPUTE": self.recomputed,
                     "VERIFIED_HIT": self.verified}.get(winner)
            if not successful or self.consumed is not None or ready is None or ready > begin:
                raise ValueError("kv_evidence_missing or duplicate consumption")
            return replace(self, consumed=end)
        if phase == "KV_EVICT" and successful:
            return replace(self, evicted=True)
        return self
