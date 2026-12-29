# SPDX-License-Identifier: Apache-2.0
"""Version 1 event callbacks. All timestamps are Unix nanoseconds from one measurement scope."""

from collections import OrderedDict
from dataclasses import dataclass, field
from fractions import Fraction
import hashlib
import json
from typing import Optional

from etrace_flight_recorder import _number
from ._publisher import WorkloadCallbacks, boundary, dependencies, label
from ._cache import CacheBlock, CacheEvidence
from ._native import SchedulerHooks
from ._native_cache import CacheScope, SplitKV
from ._scheduler import SCHEDULERS, ScheduledBatch, membership
from ._training import DistributedTraining, TrainingCallbacks, TrainingUnit

__all__ = ["CacheBlock", "CacheScope", "DistributedTraining", "InferenceCallbacks", "Latency", "Request",
           "ScheduledBatch", "SchedulerCallbacks", "SplitKV", "TrainingCallbacks", "TrainingUnit"]

_MAX_TRACKED = 16384
_STAGES = ("QUEUE", "ADMISSION", "PREEMPT", "REQUEUE", "MODEL_LOAD", "PREFILL", "DECODE")
_KV = ("KV_LOOKUP", "KV_VERIFIED_HIT", "KV_ALLOCATE", "KV_EVICT", "KV_TRANSFER_START", "KV_TRANSFER_END",
       "KV_RECOMPUTE", "KV_CONSUME")


@dataclass(frozen=True, order=True)
class Request:
    unit_key: str
    branch: str
    attempt: int

    def member(self):
        return dict(unit_key=self.unit_key, branch=self.branch, attempt=str(self.attempt))


@dataclass(frozen=True)
class Latency:
    tokens: int
    ttft_ns: Optional[int]
    itl_ns: Optional[int]
    tpot_ns: Optional[Fraction]


@dataclass
class _Progress:
    start: int
    first: Optional[int] = None
    last: Optional[int] = None
    itl: Optional[int] = None
    count: int = 0
    batch: Optional[tuple] = None
    participation: int = 0
    blocks: dict = field(default_factory=dict)
    output_details: dict = field(default_factory=dict)

    def latency(self):
        ttft = self.first - self.start if self.first is not None else None
        tpot = Fraction(self.last - self.first, self.count - 1) if self.count > 1 else None
        return Latency(self.count, ttft, self.itl, tpot)


class InferenceCallbacks(WorkloadCallbacks):
    """Explicit scheduler callbacks for SGLang and vLLM. Keep the sender alive through close()."""

    def __init__(self, sender, engine, *, measurement_scope="server", **options):
        if engine not in ("sglang", "vllm") or measurement_scope not in ("server", "gateway", "client"):
            raise ValueError("unsupported engine or measurement scope")
        self._active = {}
        self._block_count = 0
        self._attempts = OrderedDict()
        self._batches = OrderedDict()
        super().__init__(sender, engine, measurement_scope=measurement_scope, **options)

    def manifest(self):
        return dict(super().manifest(), phases=("REQUEST", "OUTPUT", "FINISH", "CANCEL", "KV_AVAILABLE") + _STAGES + _KV,
                    batch_phases=("PREFILL", "DECODE", "MIXED"), max_batch_members=256, producer_epoch=True)

    def request(self, unit_key, at_ns, *, attempt=1, branch="main"):
        self._check_owner()
        key = Request(label(unit_key), label(branch), _number(attempt, minimum=1))
        slot = (key.unit_key, key.branch)
        with self._ready:
            if len(self._active) >= _MAX_TRACKED:
                raise BufferError("active request capacity")
            if slot in self._active or self._attempts.get(slot, 0) >= attempt:
                raise ValueError("request attempt is active or retired")
            self._phase(key.member(), "REQUEST", at_ns, at_ns)
            self._active[slot] = key, _Progress(at_ns)
        return key

    def _progress(self, key, at_ns):
        if not isinstance(key, Request):
            raise ValueError("unknown request")
        state = self._active.get((key.unit_key, key.branch))
        if not state or state[0] is not key or _number(at_ns, 63, 1) < state[1].start:
            raise ValueError("foreign, retired or misordered request")
        return state[1]

    def output(self, key, at_ns, *, token_index, tokens=1, batch_id=None, generation=None, boundary_ref=None,
               draft_tokens=0, accepted_tokens=0, requires=()):
        self._check_owner()
        _number(tokens, 32, 1)
        _number(token_index)
        with self._ready:
            state = self._progress(key, at_ns)
            if token_index != state.count or (state.last is not None and at_ns < state.last):
                raise ValueError("discontinuous or out-of-order output")
            _number(state.count + tokens, 32)
            details = dict(boundary(boundary_ref), **dependencies(None, requires))
            if _number(accepted_tokens, 32) > min(_number(draft_tokens, 32), tokens):
                raise ValueError("unverified speculative output")
            if draft_tokens:
                details.update(draft_tokens=draft_tokens, accepted_tokens=accepted_tokens)
            if batch_id is not None or generation is not None:
                batch_id = label(batch_id)
                _number(generation, minimum=1)
                if not state.batch or state.batch[:2] != (batch_id, generation) or state.batch[2] > at_ns:
                    raise ValueError("missing completed batch membership")
                details.update(batch_id=batch_id, batch_generation=str(generation))
            latency = ("TTFT", state.start, at_ns) if not state.count and state.start < at_ns else None
            self._phase(key.member(), "OUTPUT", at_ns, at_ns, token_index=str(token_index),
                        output_tokens=tokens, latency=latency, **details)
            if not state.count:
                state.first = at_ns
            else:
                state.itl = at_ns - state.last
            state.last = at_ns
            state.count += tokens
            state.output_details = {k: v for k, v in details.items() if k not in ("draft_tokens", "accepted_tokens")}
            return state.latency()

    def finish(self, key, at_ns, *, result="SATISFIED"):
        self._check_owner()
        with self._ready:
            state = self._progress(key, at_ns)
            if state.last is not None and at_ns < state.last:
                raise ValueError("completion before last output")
            latency = None
            if result == "SATISFIED" and state.count == 2 and state.first < state.last:
                latency = ("TPOT", state.first, state.last)
            if result == "SATISFIED" and state.count > 2 and state.first < state.last and self._revision:
                self._phase(key.member(), "TPOT", state.first, state.last,
                            output_tokens=state.count, **state.output_details)
            self._phase(key.member(), "CANCEL" if result == "CANCELLED" else "FINISH", at_ns, at_ns,
                        result=result, latency=latency)
            slot = (key.unit_key, key.branch)
            self._block_count -= len(state.blocks)
            del self._active[slot]
            self._attempts[slot] = key.attempt
            self._attempts.move_to_end(slot)
            if len(self._attempts) > _MAX_TRACKED:
                self._attempts.popitem(last=False)
            return state.latency()

    def cancel(self, key, at_ns):
        return self.finish(key, at_ns, result="CANCELLED")

    def stage(self, key, phase, begin_ns, end_ns, *, input_tokens=0, reused_tokens=0, result="SATISFIED",
              operation_id=None, requires=(), boundary_ref=None):
        self._check_owner()
        if phase not in _STAGES or _number(reused_tokens, 32) > _number(input_tokens, 32):
            raise ValueError("invalid stage or token counts")
        with self._ready:
            state = self._progress(key, begin_ns)
            self._phase(key.member(), phase, begin_ns, end_ns, input_tokens=input_tokens, reused_tokens=reused_tokens,
                        result=result, **dependencies(operation_id, requires), **boundary(boundary_ref))
            if phase in ("PREEMPT", "REQUEUE") and result == "SATISFIED":
                state.batch = None
                state.participation += 1

    def batch(self, members, phase, begin_ns, end_ns, *, batch_id, generation, result="SATISFIED", boundary_ref=None):
        self._check_owner()
        if (self._scope != "server" or phase not in ("PREFILL", "DECODE", "MIXED")
                or result not in ("SATISFIED", "ERROR", "TIMED_OUT", "CANCELLED")
                or not isinstance(members, (list, tuple)) or not 1 <= len(members) <= 256
                or _number(begin_ns, 63, 1) > _number(end_ns, 63, 1)):
            raise ValueError("invalid batch boundary")
        batch_id = label(batch_id)
        _number(generation, minimum=1)
        with self._ready:
            for key in members:
                self._progress(key, begin_ns)
            if len(set(members)) != len(members):
                raise ValueError("duplicate batch member")
            body = dict(self._run, phase=phase, batch_id=batch_id, batch_generation=str(generation),
                        end=self._stamp(end_ns), result=result, members=[key.member() for key in sorted(members)],
                        **boundary(boundary_ref))
            event = self._event(begin_ns, batch_membership=body)
            digest = hashlib.sha256(json.dumps(event, sort_keys=True, separators=(",", ":")).encode()).digest()
            previous = self._batches.get(batch_id)
            if previous == (generation, digest):
                return False
            if previous and previous[0] >= generation:
                raise ValueError("retired or conflicting batch generation")
            self._enqueue(event)
            for key in members:
                progress = self._progress(key, begin_ns)
                progress.batch = (batch_id, generation, end_ns) if result == "SATISFIED" else None
            self._batches[batch_id] = generation, digest
            self._batches.move_to_end(batch_id)
            if len(self._batches) > _MAX_TRACKED:
                self._batches.popitem(last=False)
            return True

    def kv(self, key, phase, begin_ns, end_ns, *, model_version, cache_namespace, shard, generation,
           input_tokens=0, reused_tokens=0, result="SATISFIED"):
        self._check_owner()
        if phase not in _KV or _number(reused_tokens, 32) > _number(input_tokens, 32):
            raise ValueError("invalid KV phase or token counts")
        if (phase == "KV_VERIFIED_HIT") != bool(reused_tokens) or (reused_tokens and result != "SATISFIED"):
            raise ValueError("KV reuse requires a verified successful hit")
        with self._ready:
            self._progress(key, begin_ns)
            self._phase(key.member(), phase, begin_ns, end_ns, model_version=label(model_version),
                        cache_namespace=label(cache_namespace), kv_generation=str(_number(generation, minimum=1)),
                        shard=_number(shard, 32), input_tokens=input_tokens, reused_tokens=reused_tokens,
                        result=result)

    def _observed_eviction(self, key, block, begin_ns, end_ns):
        self._check_owner()
        with self._ready:
            current = self._active.get((key.unit_key, key.branch))
            if current and current[0] is key:
                self.cache(key, block, "KV_EVICT", begin_ns, end_ns)
                return
            self._phase(key.member(), "KV_EVICT", begin_ns, end_ns, model_id=block.model_id,
                        model_version=block.model_version, cache_namespace=block.cache_namespace,
                        kv_generation=str(block.generation), shard=block.shard, block_id=block.block_id,
                        reuse_token=block.reuse_token)

    def cache(self, key, block, phase, begin_ns, end_ns, *, transfer_id=None, producer=None, consumer=None,
              winner=None, input_tokens=0, reused_tokens=0, result="SATISFIED", boundary_ref=None,
              producer_epoch=None, operation_id=None, requires=()):
        self._check_owner()
        if (not isinstance(block, CacheBlock) or phase not in _KV + ("KV_AVAILABLE",)
                or _number(begin_ns, 63, 1) > _number(end_ns, 63, 1)
                or _number(reused_tokens, 32) > _number(input_tokens, 32)
                or (phase == "KV_VERIFIED_HIT") != bool(reused_tokens) or (reused_tokens and result != "SATISFIED")):
            raise ValueError("invalid cache evidence")
        details = dict(boundary(boundary_ref), **dependencies(operation_id, requires))
        transfer = None
        if phase in ("KV_TRANSFER_START", "KV_TRANSFER_END", "KV_AVAILABLE") or winner == "TRANSFER":
            transfer = (label(transfer_id), label(producer), label(consumer))
            if producer == consumer:
                raise ValueError("cache transfer requires distinct endpoints")
            details.update(transfer_id=transfer_id, producer=producer, consumer=consumer)
            if producer_epoch is not None:
                sending = phase == "KV_TRANSFER_START"
                if (self._scope != "server" or self._sender.host != (producer if sending else consumer)
                        or (sending and str(producer_epoch) != self._run["engine_epoch"])):
                    raise ValueError("remote cache endpoint or epoch mismatch")
                details["producer_epoch"] = str(_number(producer_epoch, minimum=1))
                transfer += (producer_epoch,)
        elif any(value is not None for value in (transfer_id, producer, consumer, producer_epoch)):
            raise ValueError("unrelated cache transfer")
        if winner is not None:
            details["winner"] = label(winner)
        with self._ready:
            progress = self._progress(key, begin_ns)
            state = progress.blocks.get(block)
            if state is None and self._block_count >= _MAX_TRACKED:
                raise BufferError("cache tracking capacity")
            next_state = (state or CacheEvidence()).transition(phase, begin_ns, end_ns, transfer,
                                                               winner, result == "SATISFIED")
            self._phase(key.member(), phase, begin_ns, end_ns, model_id=block.model_id,
                        model_version=block.model_version, cache_namespace=block.cache_namespace,
                        kv_generation=str(block.generation), shard=block.shard, block_id=block.block_id,
                        reuse_token=block.reuse_token, input_tokens=input_tokens, reused_tokens=reused_tokens,
                        result=result, **details)
            progress.blocks[block] = next_state
            if state is None:
                self._block_count += 1


class SchedulerCallbacks(InferenceCallbacks):
    """Version-pinned scheduler extraction with separate observed completion."""

    def __init__(self, sender, engine, *, engine_version, **options):
        if (engine, engine_version) not in SCHEDULERS:
            raise ValueError("unsupported scheduler version")
        self._schema = SCHEDULERS[(engine, engine_version)]
        super().__init__(sender, engine, engine_version=engine_version, measurement_scope="server", **options)

    def manifest(self):
        return dict(super().manifest(), scheduler_schema=self._schema, boundary="host",
                    native_membership=True, native_phase=self._kind == "sglang")

    def scheduled(self, native, handles, begin_ns, *, batch_id, generation, phase=None):
        self._check_owner()
        phase, keys = membership(self._kind, native, handles, phase)
        with self._ready:
            participants = tuple(self._progress(key, begin_ns).participation for key in keys)
            return ScheduledBatch(keys, participants, phase, begin_ns, label(batch_id), _number(generation, minimum=1))

    def attach(self, scheduler, *, request_identity=None, cache=None, split=None, model_loader=None,
               load_requests=None, phase_sink=None, model_runner=None):
        """Install and restore instance-local callbacks on the scheduler thread."""
        return SchedulerHooks(self, scheduler, request_identity, cache, split, model_loader, load_requests,
                              phase_sink, model_runner)

    def _current_members(self, scheduled):
        self._check_owner()
        with self._ready:
            members = []
            for key, generation in zip(scheduled.members, scheduled.participation):
                state = self._active.get((key.unit_key, key.branch))
                if state and state[0] is key and state[1].participation == generation:
                    members.append(key)
            return frozenset(members)

    def completed(self, scheduled, end_ns, *, result="SATISFIED", boundary_ref=None):
        self._check_owner()
        if not isinstance(scheduled, ScheduledBatch):
            raise ValueError("invalid scheduler snapshot")
        with self._ready:
            current = tuple(self._progress(key, scheduled.begin_ns).participation for key in scheduled.members)
            if current != scheduled.participation:
                raise ValueError("stale participation interval")
            return self.batch(scheduled.members, scheduled.phase, scheduled.begin_ns, end_ns,
                              batch_id=scheduled.batch_id, generation=scheduled.generation,
                              result=result, boundary_ref=boundary_ref)
