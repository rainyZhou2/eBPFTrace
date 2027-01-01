# SPDX-License-Identifier: Apache-2.0
"""Host training boundaries within one explicit distributed job attempt."""

from contextlib import contextmanager
from dataclasses import dataclass
import hashlib
import json
import os
import time

from etrace_flight_recorder import _number
from ._publisher import WorkloadCallbacks, boundary, dependencies, label

_TRAINING = ("STEP", "TRAINING_SCHEDULE", "MOE_DISPATCH", "DATALOADER", "H2D", "FORWARD", "BACKWARD", "OPTIMIZER", "COLLECTIVE",
             "CHECKPOINT_START", "CHECKPOINT_WAIT", "CHECKPOINT_WRITE", "CHECKPOINT_CONTENTION",
             "PIPELINE_BUBBLE", "GRADIENT_ACCUMULATION", "MOE_ROUTE", "MOE_EXPERT", "MOE_COMBINE")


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

    def _fields(self, unit):
        return {}

    def phase(self, unit, phase, begin_ns, end_ns, *, attempt=1, result="SATISFIED", boundary_ref=None,
              operation_id=None, requires=(), checkpoint_id=None, resource_id=None, expert_id=None, routed_tokens=0,
              expected_contributors=0, schedule_id=None, expected_experts=()):
        self._check_owner()
        if not isinstance(unit, TrainingUnit) or phase not in _TRAINING:
            raise ValueError("invalid training unit or phase")
        member = dict(unit_key=unit.token(), branch="main", attempt=str(_number(attempt, minimum=1)))
        details = dependencies(operation_id, requires)
        if schedule_id is not None:
            if not operation_id or (phase == "TRAINING_SCHEDULE" and schedule_id != operation_id):
                raise ValueError("invalid schedule reference")
            details["schedule_id"] = label(schedule_id)
        if expected_experts or (phase == "MOE_DISPATCH" and schedule_id is not None):
            if (phase != "MOE_DISPATCH" or not isinstance(expected_experts, (list, tuple))
                    or not 1 <= len(expected_experts) <= 64 or len(expected_experts) != expected_contributors):
                raise ValueError("invalid expert set")
            experts = sorted(_number(expert, 32) for expert in expected_experts)
            if len(set(experts)) != len(experts):
                raise ValueError("duplicate expert")
            details["expected_experts"] = experts
        declaration = phase in ("TRAINING_SCHEDULE", "MOE_DISPATCH")
        if declaration and (not operation_id or not expected_contributors or
                            (phase == "TRAINING_SCHEDULE" and unit.microbatch) or
                            (phase == "MOE_DISPATCH" and self._fields(unit).get("parallel_mode") != "MOE")):
            raise ValueError("invalid training declaration")
        if _number(expected_contributors, 32):
            if (expected_contributors > 64 or (declaration and requires)
                    or (not declaration and len(requires) != expected_contributors)):
                raise ValueError("incomplete training contributors")
            details["expected_contributors"] = expected_contributors
        if details and not isinstance(self, DistributedTraining):
            raise ValueError("operation binding requires distributed scope")
        if checkpoint_id is not None or phase in ("CHECKPOINT_WRITE", "CHECKPOINT_CONTENTION"):
            if not phase.startswith("CHECKPOINT_"):
                raise ValueError("unexpected checkpoint identifier")
            details["checkpoint_id"] = label(checkpoint_id)
        if resource_id is not None or phase == "CHECKPOINT_CONTENTION":
            if phase not in ("CHECKPOINT_WRITE", "CHECKPOINT_CONTENTION"):
                raise ValueError("unexpected checkpoint resource")
            details["resource_id"] = label(resource_id)
        if phase in ("MOE_ROUTE", "MOE_EXPERT"):
            details.update(expert_id=_number(expert_id, 32), routed_tokens=_number(routed_tokens, 32, 1))
        elif expert_id is not None or routed_tokens:
            raise ValueError("unexpected expert routing")
        latency = None
        if phase == "STEP" and result == "SATISFIED" and _number(begin_ns, 63, 1) < _number(end_ns, 63, 1):
            latency = ("STEP", begin_ns, end_ns)
        with self._ready:
            self._phase(member, phase, begin_ns, end_ns, result=result, latency=latency,
                        **self._fields(unit), **boundary(boundary_ref), **details)


class DistributedTraining(TrainingCallbacks):
    """A rank observes only its own phases, even under a global ALL completion contract."""

    def __init__(self, sender, *, parallel_mode, rank, world_size, step_contract, native_library=None, **options):
        if (_number(rank, 32) >= _number(world_size, 32, 1) or world_size > 65536
                or parallel_mode not in ("DDP", "FSDP", "TP", "PP", "MOE") or step_contract not in ("LOCAL", "ALL")):
            raise ValueError("invalid distributed training scope")
        ranks = list(range(world_size)) if step_contract == "ALL" else [rank]
        digest = hashlib.sha256(json.dumps(ranks, separators=(",", ":")).encode()).hexdigest()
        self._distributed = dict(rank=rank, world_size=world_size, parallel_mode=parallel_mode,
                                 step_contract=step_contract, rank_set_digest=digest)
        self._native_library = native_library
        self._native = None
        self._native_group = None
        super().__init__(sender, **options)

    @classmethod
    def from_torch(cls, sender, **options):
        import torch
        from torch import distributed

        if not distributed.is_available() or not distributed.is_initialized():
            raise RuntimeError("initialize the distributed process group before tracing")
        return cls(sender, rank=distributed.get_rank(), world_size=distributed.get_world_size(),
                   engine_version=str(torch.__version__), **options)

    def manifest(self):
        return dict(super().manifest(), **self._distributed)

    def _fields(self, unit):
        if unit.rank != self._distributed["rank"]:
            raise ValueError("training phase belongs to a different rank")
        return dict(self._distributed, global_step=str(unit.global_step), microbatch=str(unit.microbatch),
                    pipeline_stage=unit.pipeline_stage, parallel_group=unit.parallel_group)

    def bind_phase(self, phase, *, parallel_group):
        """Bind plain synchronous boundaries at microbatch and stage zero to one explicit rank group."""
        from ._training_native import TrainingStream

        if phase not in ("STEP", "COLLECTIVE"):
            raise ValueError("unsupported bound training phase")
        group = label(parallel_group)
        rank = self._distributed["rank"]

        def ordinary(step, begin_ns, end_ns):
            self.phase(TrainingUnit(step, 0, 0, group, rank), phase, begin_ns, end_ns)

        self._check_owner()
        if self._native_library is None or not self._revision:
            return ordinary
        candidate = None
        if self._native is None:
            if self._observed.get() or self._cuda.get():
                raise ValueError("bind training phases outside CUDA submission scopes")
            unit = TrainingUnit(0, 0, 0, group, rank)
            member = dict(unit_key=unit.token(), branch="main", attempt="1")
            template = self._phase_event(member, phase, 1, 1, "SATISFIED", self._fields(unit))
            candidate = TrainingStream(self._native_library, self._sender, template, self._pending.maxlen)
        try:
            with self._ready:
                self._check_owner()
                if self._native is None:
                    self._native, candidate = candidate, None
                    self._native_group = group
                elif self._native_group != group:
                    raise ValueError("bound phase group changed")
                return self._native.bind(self, phase, ordinary)
        finally:
            if candidate is not None:
                candidate.close(self, 1.0)

    def close(self, timeout=5.0):
        if type(timeout) not in (int, float) or not 0 < timeout <= 300 or self._owner != os.getpid():
            return super().close(timeout)
        deadline = time.monotonic() + timeout
        try:
            super().close(timeout)
        finally:
            if self._native is not None:
                self._native.close(self, max(0, deadline - time.monotonic()))

    def iteration(self, global_step, *, parallel_group, microbatches, pipeline_ranks=(), attempt=1):
        """Bind measured work using the actual step schedule. Use one recorder per trainer thread."""
        from ._iteration import Iteration

        self._check_owner()
        return Iteration(self, _number(global_step), label(parallel_group), microbatches, pipeline_ranks,
                         _number(attempt, minimum=1))

    @contextmanager
    def span(self, unit, phase, *, attempt=1, boundary_ref=None):
        """Wrap a synchronous host boundary. Never inserts a barrier or GPU synchronization."""
        self._check_owner()
        if not isinstance(unit, TrainingUnit) or phase not in _TRAINING:
            raise ValueError("invalid training unit or phase")
        unit.token()
        self._fields(unit)
        _number(attempt, minimum=1)
        boundary(boundary_ref)
        token = self._submission_begin()
        begin = time.time_ns()
        try:
            yield
        except BaseException:
            self._submission_end(token)
            try:
                self.phase(unit, phase, begin, time.time_ns(), attempt=attempt, result="ERROR")
            except (ValueError, RuntimeError):
                with self._ready:
                    self.dropped += 1
            raise
        else:
            end = time.time_ns()
            with self._submission(self._submission_end(token)):
                self.phase(unit, phase, begin, end, attempt=attempt, boundary_ref=boundary_ref)
