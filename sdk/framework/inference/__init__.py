# SPDX-License-Identifier: Apache-2.0
"""Version 1 event callbacks. All timestamps are Unix nanoseconds from one measurement scope."""

from collections import OrderedDict
from dataclasses import dataclass
from fractions import Fraction
import hashlib
import json
from typing import Optional

from etrace_flight_recorder import _number
from ._publisher import WorkloadCallbacks, label

_MAX_TRACKED = 16384
_STAGES = ("QUEUE", "ADMISSION", "PREEMPT", "REQUEUE", "MODEL_LOAD", "PREFILL", "DECODE")
_KV = ("KV_LOOKUP", "KV_VERIFIED_HIT", "KV_ALLOCATE", "KV_EVICT", "KV_TRANSFER_START", "KV_TRANSFER_END",
       "KV_RECOMPUTE", "KV_CONSUME")
_TRAINING = ("STEP", "DATALOADER", "H2D", "FORWARD", "BACKWARD", "OPTIMIZER", "COLLECTIVE",
             "CHECKPOINT_START", "CHECKPOINT_WAIT")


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
        self._attempts = OrderedDict()
        self._batches = OrderedDict()
        super().__init__(sender, engine, measurement_scope=measurement_scope, **options)

    def manifest(self):
        return dict(super().manifest(), phases=("REQUEST", "OUTPUT", "FINISH", "CANCEL") + _STAGES + _KV,
                    batch_phases=("PREFILL", "DECODE", "MIXED"), max_batch_members=256)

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

    def output(self, key, at_ns, *, token_index, tokens=1, batch_id=None, generation=None, boundary_ref=None):
        self._check_owner()
        _number(tokens, 32, 1)
        _number(token_index)
        with self._ready:
            state = self._progress(key, at_ns)
            if token_index != state.count or (state.last is not None and at_ns < state.last):
                raise ValueError("discontinuous or out-of-order output")
            _number(state.count + tokens)
            details = {}
            if batch_id is not None or generation is not None:
                batch_id = label(batch_id)
                _number(generation, minimum=1)
                if not state.batch or state.batch[:2] != (batch_id, generation) or state.batch[2] > at_ns:
                    raise ValueError("missing completed batch membership")
                details.update(batch_id=batch_id, batch_generation=str(generation))
            if boundary_ref is not None:
                if not isinstance(boundary_ref, tuple) or len(boundary_ref) != 2:
                    raise ValueError("invalid boundary reference")
                source, sequence = boundary_ref
                details["boundary_ref"] = dict(source_instance=label(source), sequence=str(_number(sequence, minimum=1)))
            latency = ("TTFT", state.start, at_ns) if not state.count and state.start < at_ns else None
            self._phase(key.member(), "OUTPUT", at_ns, at_ns, token_index=str(token_index),
                        output_tokens=tokens, latency=latency, **details)
            if not state.count:
                state.first = at_ns
            else:
                state.itl = at_ns - state.last
            state.last = at_ns
            state.count += tokens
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
            self._phase(key.member(), "CANCEL" if result == "CANCELLED" else "FINISH", at_ns, at_ns,
                        result=result, latency=latency)
            slot = (key.unit_key, key.branch)
            del self._active[slot]
            self._attempts[slot] = key.attempt
            self._attempts.move_to_end(slot)
            if len(self._attempts) > _MAX_TRACKED:
                self._attempts.popitem(last=False)
            return state.latency()

    def cancel(self, key, at_ns):
        return self.finish(key, at_ns, result="CANCELLED")

    def stage(self, key, phase, begin_ns, end_ns, *, input_tokens=0, reused_tokens=0, result="SATISFIED"):
        self._check_owner()
        if phase not in _STAGES or _number(reused_tokens, 32) > _number(input_tokens, 32):
            raise ValueError("invalid stage or token counts")
        with self._ready:
            state = self._progress(key, begin_ns)
            self._phase(key.member(), phase, begin_ns, end_ns, input_tokens=input_tokens, reused_tokens=reused_tokens,
                        result=result)
            if phase in ("PREEMPT", "REQUEUE") and result == "SATISFIED":
                state.batch = None

    def batch(self, members, phase, begin_ns, end_ns, *, batch_id, generation, result="SATISFIED"):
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
                        end=self._stamp(end_ns), result=result, members=[key.member() for key in sorted(members)])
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


@dataclass(frozen=True)
class TrainingUnit:
    global_step: int
    microbatch: int
    pipeline_stage: int
    parallel_group: str
    rank: int

    def token(self):
        scope = [_number(self.global_step), _number(self.microbatch), _number(self.pipeline_stage, 32),
                 label(self.parallel_group), _number(self.rank, 32)]
        return hashlib.sha256(json.dumps(scope, separators=(",", ":")).encode()).hexdigest()


class TrainingCallbacks(WorkloadCallbacks):
    """Only an explicitly completed STEP is eligible for the baseline latency signal."""

    def __init__(self, sender, **options):
        super().__init__(sender, "training", measurement_scope="training", **options)

    def manifest(self):
        return dict(super().manifest(), phases=_TRAINING)

    def phase(self, unit, phase, begin_ns, end_ns, *, attempt=1, result="SATISFIED"):
        self._check_owner()
        if not isinstance(unit, TrainingUnit) or phase not in _TRAINING:
            raise ValueError("invalid training unit or phase")
        member = dict(unit_key=unit.token(), branch="main", attempt=str(_number(attempt, minimum=1)))
        latency = None
        if phase == "STEP" and result == "SATISFIED" and _number(begin_ns, 63, 1) < _number(end_ns, 63, 1):
            latency = ("STEP", begin_ns, end_ns)
        with self._ready:
            self._phase(member, phase, begin_ns, end_ns, result=result, latency=latency)
