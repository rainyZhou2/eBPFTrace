# SPDX-License-Identifier: Apache-2.0
"""Structured host-side observations for one non-interleaved training step."""

from concurrent.futures import CancelledError, ThreadPoolExecutor, TimeoutError
from contextlib import contextmanager
from dataclasses import dataclass, replace
import hashlib
import json
import threading
import time

from etrace_flight_recorder import _number
from ._publisher import label
from ._training import TrainingUnit


def _operation(unit, phase, *qualifiers):
    # The same logical edge can be reported on different ranks in either arrival order.
    scope = [unit.token(), phase, *qualifiers]
    return hashlib.sha256(json.dumps(scope, separators=(",", ":")).encode()).hexdigest()


@dataclass(frozen=True)
class _Checkpoint:
    callbacks: object
    unit: TrainingUnit
    attempt: int
    checkpoint_id: str
    resource_id: str
    operation: str
    future: object


class Iteration:
    def __init__(self, callbacks, step, group, microbatches, ranks, attempt):
        self._cb = callbacks
        self._thread = threading.get_ident()
        self._count = _number(microbatches, 32, 1)
        self._attempt = attempt
        config = callbacks._distributed
        self._world, self._mode = config["world_size"], config["parallel_mode"]
        if self._count > 64 or not isinstance(ranks, (tuple, list)) or len(ranks) > self._world:
            raise ValueError("invalid microbatch or pipeline capacity")
        self._ranks = tuple(ranks)
        rank = config["rank"]
        if self._mode == "PP":
            if (rank not in ranks or any(_number(r, 32) >= self._world for r in ranks)
                    or len(set(ranks)) != len(ranks)):
                raise ValueError("invalid pipeline rank mapping")
        elif ranks:
            raise ValueError("unexpected pipeline ranks")
        self._base = TrainingUnit(step, 0, self._ranks.index(rank) if ranks else 0, group, rank)
        self._observed = set()
        self._routes = {}
        self._joins = []
        self._done = False
        self._schedule = _operation(self._base, "TRAINING_SCHEDULE")
        declared = time.time_ns()
        self._record(self._base, "TRAINING_SCHEDULE", declared, declared, expected=self._count)

    def _unit(self, microbatch):
        self._cb._check_owner()
        if self._done or threading.get_ident() != self._thread:
            raise RuntimeError("closed iteration or different trainer thread")
        if _number(microbatch) >= self._count:
            raise ValueError("microbatch outside training step")
        return replace(self._base, microbatch=microbatch)

    def attach(self, trainer, *, model=None, optimizer=None, checkpoint_executor=None, checkpoint_identity=None):
        from ._training_hooks import TrainingHooks
        return TrainingHooks(self, trainer, model, optimizer, checkpoint_executor, checkpoint_identity)

    def _record(self, unit, phase, begin, end, *, keys=(), parents=(), expected=0, **fields):
        op = _operation(unit, phase, *keys)
        if op in self._observed:
            raise ValueError("duplicate operation in this iteration")
        if len(self._observed) >= 16384:
            raise BufferError("iteration operation capacity")
        self._cb.phase(unit, phase, begin, end, operation_id=op, attempt=self._attempt,
                       requires=parents, expected_contributors=expected, schedule_id=self._schedule, **fields)
        self._observed.add(op)
        return op

    def _adjacent(self, unit, direction):
        if direction not in ("FORWARD", "BACKWARD"):
            raise ValueError("pipeline direction required")
        stage = unit.pipeline_stage + (-1 if direction == "FORWARD" else 1)
        if not 0 <= stage < len(self._ranks):
            return None
        return _operation(replace(unit, rank=self._ranks[stage], pipeline_stage=stage), direction)

    def phase(self, phase, begin_ns, end_ns, *, microbatch=0, direction=None, result="SATISFIED", boundary_ref=None):
        if phase in ("STEP", "OPTIMIZER", "GRADIENT_ACCUMULATION"):
            microbatch = self._count - 1
        unit = self._unit(microbatch)
        parents, keys, expected = [], (), 0
        if direction is not None and phase != "PIPELINE_BUBBLE":
            raise ValueError("unexpected pipeline direction")
        if phase == "PIPELINE_BUBBLE":
            producer = self._adjacent(unit, direction)
            if producer is None:
                raise ValueError("pipeline wait has no adjacent producer")
            keys = (direction,)
            parents.append(producer)
            expected = 1
        elif phase in ("FORWARD", "BACKWARD"):
            if self._ranks:
                bubble = _operation(unit, "PIPELINE_BUBBLE", phase)
                producer = self._adjacent(unit, phase)
                if producer:
                    parents.append(bubble if bubble in self._observed else producer)
            local = _operation(unit, "H2D" if phase == "FORWARD" else "FORWARD")
            if local in self._observed:
                parents.append(local)
            combined = _operation(unit, "MOE_COMBINE")
            if phase == "BACKWARD" and combined in self._observed:
                parents.append(combined)
        elif phase == "GRADIENT_ACCUMULATION":
            expected = self._count
            parents = [_operation(self._unit(i), "BACKWARD") for i in range(self._count)]
        elif phase == "COLLECTIVE":
            grad = _operation(unit, "GRADIENT_ACCUMULATION")
            if grad in self._observed:
                parents.append(grad)
        elif phase == "OPTIMIZER":
            grad = _operation(unit, "GRADIENT_ACCUMULATION")
            collective = _operation(unit, "COLLECTIVE")
            if grad in self._observed:
                parents = [collective if collective in self._observed else grad]
                expected = 1
            else:
                expected = self._count
                parents = [_operation(self._unit(i), "BACKWARD") for i in range(self._count)]
        elif phase == "STEP":
            opt = _operation(unit, "OPTIMIZER")
            parents = ([opt] if opt in self._observed else []) + self._joins
        elif phase == "MOE_COMBINE":
            if microbatch not in self._routes:
                raise ValueError("missing expert dispatch")
            expected, parents = self._routes[microbatch]
        elif phase == "H2D":
            loader = _operation(unit, "DATALOADER")
            if loader in self._observed:
                parents.append(loader)
        elif phase != "DATALOADER":
            raise ValueError("unsupported iteration boundary")
        self._record(unit, phase, begin_ns, end_ns, keys=keys, parents=parents, expected=expected, result=result,
                     boundary_ref=boundary_ref)
        self._done = phase == "STEP"

    @contextmanager
    def span(self, phase, **options):
        token = self._cb._submission_begin()
        begin = time.time_ns()
        try:
            yield
        except BaseException:
            self._cb._submission_end(token)
            try:
                self.phase(phase, begin, time.time_ns(), result="ERROR", **options)
            except (ValueError, RuntimeError, BufferError):
                self._cb._drop("training_callback_error")
            raise
        else:
            end = time.time_ns()
            with self._cb._submission(self._cb._submission_end(token)):
                self.phase(phase, begin, end, **options)

    def route(self, begin_ns, end_ns, *, experts, microbatch=0):
        unit = self._unit(microbatch)
        if (self._mode != "MOE" or microbatch in self._routes or not isinstance(experts, dict)
                or not 1 <= len(experts) <= 64):
            raise ValueError("missing, duplicate or oversized expert dispatch")
        for expert, (rank, tokens) in experts.items():
            _number(expert, 32)
            _number(tokens, 32, 1)
            if _number(rank, 32) >= self._world:
                raise ValueError("expert rank outside world")
        self._record(unit, "MOE_DISPATCH", begin_ns, end_ns, expected=len(experts), expected_experts=tuple(experts))
        parents = []
        for expert, (rank, tokens) in sorted(experts.items()):
            self._record(unit, "MOE_ROUTE", begin_ns, end_ns, keys=(expert, rank), expert_id=expert,
                         routed_tokens=tokens)
            parents.append(_operation(replace(unit, rank=rank), "MOE_EXPERT", expert, unit.rank))
        self._routes[microbatch] = len(experts), parents

    def expert(self, begin_ns, end_ns, *, source_rank, expert_id, routed_tokens, microbatch=0):
        unit = self._unit(microbatch)
        if self._mode != "MOE" or _number(source_rank, 32) >= self._world:
            raise ValueError("invalid expert source")
        route = _operation(replace(unit, rank=source_rank), "MOE_ROUTE", _number(expert_id, 32), unit.rank)
        self._record(unit, "MOE_EXPERT", begin_ns, end_ns, keys=(expert_id, source_rank), parents=(route,), expected=1,
                     expert_id=expert_id, routed_tokens=routed_tokens)

    def submit_checkpoint(self, executor, write, *, checkpoint_id, resource_id):
        """Use the application's thread pool. The application drains it before closing callbacks."""
        if not isinstance(executor, ThreadPoolExecutor) or not callable(write):
            raise ValueError("expected an application thread pool and checkpoint writer")
        task, run = self._checkpoint_writer(write, checkpoint_id, resource_id)
        return replace(task, future=executor.submit(run))

    def _checkpoint_writer(self, write, checkpoint_id, resource_id):
        unit = self._unit(self._count - 1)
        cb, attempt, schedule = self._cb, self._attempt, self._schedule
        keys = (label(checkpoint_id),)
        details = dict(checkpoint_id=checkpoint_id, resource_id=label(resource_id))
        start = time.time_ns()
        submitted = self._record(unit, "CHECKPOINT_START", start, start, keys=keys, checkpoint_id=checkpoint_id)
        operation = _operation(unit, "CHECKPOINT_WRITE", checkpoint_id)

        def run():
            begin, outcome = time.time_ns(), "ERROR"
            try:
                value = write()
                outcome = "SATISFIED"
                return value
            finally:
                try:
                    cb.phase(unit, "CHECKPOINT_WRITE", begin, time.time_ns(), result=outcome, attempt=attempt,
                             operation_id=operation, requires=(submitted,), expected_contributors=1,
                             schedule_id=schedule, **details)
                except (RuntimeError, ValueError, BufferError):
                    cb._drop("training_callback_error")

        return _Checkpoint(cb, unit, attempt, checkpoint_id, resource_id, operation, None), run

    def wait_checkpoint(self, task, *, timeout, resource_id=None):
        """Supply resource_id only for an actual resource-reuse fence against the writer."""
        unit = self._unit(self._count - 1)
        if (not isinstance(task, _Checkpoint) or task.callbacks is not self._cb or task.attempt != self._attempt
                or task.unit.parallel_group != unit.parallel_group or task.unit.global_step > unit.global_step
                or (resource_id is not None and resource_id != task.resource_id)
                or type(timeout) not in (float, int) or not 0 < timeout <= 86400):
            raise ValueError("invalid checkpoint join")
        return self._join(unit, task, resource_id, lambda: task.future.result(timeout=timeout))

    def _join(self, unit, task, resource_id, wait):
        begin = time.time_ns()
        contended = resource_id is not None and task.future.running()
        phase = "CHECKPOINT_CONTENTION" if contended else "CHECKPOINT_WAIT"
        outcome = "ERROR"
        try:
            value = wait()
            outcome = "SATISFIED"
            return value
        except TimeoutError:
            if not task.future.done():
                outcome = "TIMED_OUT"
            raise
        except CancelledError:
            outcome = "CANCELLED"
            raise
        finally:
            try:
                op = self._record(unit, phase, begin, time.time_ns(), keys=(task.operation, begin),
                                  parents=(task.operation,), expected=1, checkpoint_id=task.checkpoint_id,
                                  resource_id=resource_id if contended else None, result=outcome)
                if outcome == "SATISFIED":
                    self._joins.append(op)
            except (ValueError, RuntimeError, BufferError):
                self._cb._drop("training_callback_error")
