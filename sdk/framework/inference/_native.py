# SPDX-License-Identifier: Apache-2.0
"""Instance-local host callbacks for the scheduler versions in _scheduler.SCHEDULERS."""

from contextlib import ExitStack
from functools import wraps
import importlib.metadata
import secrets
import threading
import time
import weakref


def _arg(args, kwargs, name, index=0):
    return args[index] if len(args) > index else kwargs[name]


def _vllm_outcome(reason):
    if reason is None:
        return None
    if isinstance(reason, bool) or not isinstance(reason, int):
        return "ERROR"
    return {0: "SATISFIED", 1: "SATISFIED", 2: "CANCELLED"}.get(reason, "ERROR")


def _sglang_outcome(req):
    if not req.finished():
        return None
    reason = getattr(req, "finished_reason", None)
    return "SATISFIED" if getattr(reason, "is_error", None) is False else "ERROR"


class SchedulerHooks:
    """Attach on a quiescent, single-threaded scheduler. No model or token objects are retained."""

    def __init__(self, callbacks, scheduler, request_identity):
        self._cb = callbacks
        self._scheduler = scheduler
        self._identity = request_identity
        self._owner = threading.get_ident()
        self._handles = {}
        self._queued = {}
        self._counts = {}
        self._pending = {}
        self._generation = 0
        self._batch = secrets.token_hex(16)
        self._restore = None
        self.errors = 0

    def __enter__(self):
        self._cb._check_owner()
        if self._restore is not None:
            raise RuntimeError("scheduler hooks already active")
        engine = self._cb._kind
        if importlib.metadata.version(engine) != self._cb._run["engine_version"]:
            raise ValueError("installed scheduler version mismatch")
        names = (("_add_request_to_queue", "run_batch", "process_batch_result", "abort_request")
                 if engine == "sglang" else ("add_request", "schedule", "update_from_output", "finish_requests"))
        with ExitStack() as stack:
            for name in names:
                original = getattr(self._scheduler, name)
                if not callable(original) or getattr(original, "_etrace_attached", False):
                    raise ValueError("unsupported or already instrumented scheduler")
                wrapper = self._wrap(name, original)
                owned = name in vars(self._scheduler)
                setattr(self._scheduler, name, wrapper)
                stack.callback(self._undo, name, wrapper, original, owned)
            self._restore = stack.pop_all()
        return self

    def _undo(self, name, wrapper, original, owned):
        if getattr(self._scheduler, name, None) is not wrapper:
            self.errors += 1
        elif owned:
            setattr(self._scheduler, name, original)
        else:
            delattr(self._scheduler, name)

    def __exit__(self, *args):
        self._restore.close()
        self._restore = None
        self._pending.clear()
        for rid in tuple(self._handles):
            self._observe(self._retire, rid, time.time_ns(), "ERROR")

    def _observe(self, function, *args):
        try:
            if threading.get_ident() != self._owner:
                raise RuntimeError("scheduler thread changed")
            function(*args)
        except Exception:
            # Library callbacks must preserve both scheduler return values and scheduler exceptions.
            self._gap("scheduler_callback_error")

    def _gap(self, reason):
        self.errors += 1
        self._cb._drop(reason)

    def _wrap(self, name, original):
        @wraps(original)
        def wrapped(*args, **kwargs):
            begin = time.time_ns()
            result = original(*args, **kwargs)
            self._observe(self._after, name, args, kwargs, result, begin, time.time_ns())
            return result

        wrapped._etrace_attached = True
        return wrapped

    def _after(self, name, args, kwargs, result, begin, end):
        if name in ("_add_request_to_queue", "add_request"):
            sgl = name == "_add_request_to_queue"
            rid = _arg(args, kwargs, "req").rid if sgl else _arg(args, kwargs, "request").request_id
            if not isinstance(rid, str) or not 1 <= len(rid) <= 256:
                raise ValueError("invalid native request")
            if rid in self._handles:
                if not sgl:
                    raise ValueError("duplicate request")
                self._cb.stage(self._handles[rid], "PREEMPT", begin, begin)
                self._cb.stage(self._handles[rid], "REQUEUE", end, end)
            else:
                key, attempt, branch = self._identity(rid) if self._identity else (secrets.token_hex(16), 1, "main")
                self._handles[rid] = self._cb.request(key, begin, attempt=attempt, branch=branch)
                self._counts[rid] = 0
            self._queued[rid] = end
        elif name == "abort_request":
            signal = _arg(args, kwargs, "recv_req")
            for rid in tuple(self._handles):
                if signal.abort_all or rid.startswith(signal.rid):
                    self._retire(rid, end, "CANCELLED")
        elif name == "finish_requests":
            ids = _arg(args, kwargs, "request_ids")
            if isinstance(ids, str):
                ids = (ids,)
            if not isinstance(ids, (list, tuple, set, frozenset)):
                raise ValueError("unavailable cancellation membership")
            for rid in ids:
                if rid in self._handles:
                    self._retire(rid, end, "CANCELLED")
        elif name == "run_batch":
            batch = _arg(args, kwargs, "batch")
            if len(batch.reqs) > 256:
                raise ValueError("scheduler batch capacity")
            if batch.reqs:
                self._dispatch(batch, result, begin, None, tuple(r.rid for r in batch.reqs))
        elif name == "schedule":
            self._vllm_schedule(result, begin)
        elif name == "process_batch_result":
            batch = _arg(args, kwargs, "batch")
            if len(batch.reqs) > 256:
                raise ValueError("scheduler batch capacity")
            if batch.reqs:
                outputs = [(r.rid, len(r.output_ids) - self._counts.get(r.rid, 0), _sglang_outcome(r))
                           for r in batch.reqs]
                self._complete(_arg(args, kwargs, "result", 1), outputs, end)
        else:
            batch = _arg(args, kwargs, "scheduler_output")
            if batch.num_scheduled_tokens:
                outputs = [(o.request_id, len(o.new_token_ids), _vllm_outcome(o.finish_reason))
                           for group in result.values() for o in group.outputs]
                self._complete(batch, outputs, end)

    def _vllm_schedule(self, native, begin):
        counts = native.num_scheduled_tokens
        if not counts:
            return
        if len(counts) > 256:
            raise ValueError("scheduler batch capacity")
        cached = native.scheduled_cached_reqs
        if len(cached.req_ids) > 256 or len(cached.req_ids) != len(cached.resumed_from_preemption):
            raise ValueError("invalid preemption evidence")
        for rid, resumed in zip(cached.req_ids, cached.resumed_from_preemption):
            if resumed:
                # The resume flag proves a transition, but carries no preemption duration.
                self._cb.stage(self._handles[rid], "PREEMPT", begin, begin)
                self._cb.stage(self._handles[rid], "REQUEUE", begin, begin)
        modes = set()
        for rid, count in counts.items():
            request = self._scheduler.requests[rid]
            # vLLM 0.11.0 updates the computed count before schedule() returns.
            prior = request.num_computed_tokens - count
            if prior < 0:
                raise ValueError("invalid computed token delta")
            modes.add("PREFILL" if prior < request.num_prompt_tokens else "DECODE")
        phase = next(iter(modes)) if len(modes) == 1 else "MIXED"
        self._dispatch(native, native, begin, phase, tuple(counts))

    def _dispatch(self, native, ticket, begin, phase, ids):
        if len(self._pending) >= 64:
            self._pending = {k: v for k, v in self._pending.items() if v[0]() is not None}
        if len(self._pending) >= 64 or (id(ticket) in self._pending and self._pending[id(ticket)][0]() is ticket):
            raise BufferError("scheduler dispatch capacity or reused ticket")
        self._generation += 1
        snapshot = self._cb.scheduled(native, self._handles, begin, batch_id=self._batch,
                                      generation=self._generation, phase=phase)
        self._pending[id(ticket)] = weakref.ref(ticket), snapshot, ids
        for rid in ids:
            queued = self._queued.pop(rid, None)
            if queued is not None:
                self._cb.stage(self._handles[rid], "QUEUE", queued, begin)

    def _complete(self, ticket, outputs, end):
        ref, snapshot, ids = self._pending.pop(id(ticket))
        if ref() is not ticket or len({row[0] for row in outputs}) != len(outputs):
            raise ValueError("ambiguous completion")
        members = dict(zip(ids, snapshot.members))
        current = self._cb._current_members(snapshot)
        active = {rid for rid, member in members.items() if member in current and self._handles.get(rid) is member}
        if any(rid not in members or (rid in active and count < 0) for rid, count, _ in outputs):
            raise ValueError("invalid scheduler output")
        binding = {}
        if len(active) == len(ids):
            self._cb.completed(snapshot, end)
            binding = dict(batch_id=snapshot.batch_id, generation=snapshot.generation)
        else:
            self._gap("workload_unverified_batch")
        for rid, count, outcome in outputs:
            if rid not in active:
                continue
            if count:
                self._cb.output(members[rid], end, token_index=self._counts[rid], tokens=count, **binding)
                self._counts[rid] += count
            if outcome is not None:
                self._retire(rid, end, outcome)

    def _retire(self, rid, end, result):
        self._cb.finish(self._handles[rid], end, result=result)
        del self._handles[rid], self._counts[rid]
        self._queued.pop(rid, None)
