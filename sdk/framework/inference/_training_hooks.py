# SPDX-License-Identifier: Apache-2.0
"""Opt-in instance hooks for synchronous host operations and dedicated checkpoint executors."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import replace
from functools import wraps
import inspect
import time


_METHODS = {
    "forward": "FORWARD", "backward": "BACKWARD", "optimizer_step": "OPTIMIZER",
    "load_batch": "DATALOADER", "to_device": "H2D", "accumulate_gradients": "GRADIENT_ACCUMULATION",
    "recv_forward": "PIPELINE_BUBBLE", "recv_backward": "PIPELINE_BUBBLE",
    "route": "MOE_ROUTE", "expert": "MOE_EXPERT", "combine": "MOE_COMBINE",
    "collective": "COLLECTIVE", "step": "STEP",
}


class TrainingHooks:
    """Attach before entry and detach after the last operation. No global framework mutation."""

    def __init__(self, iteration, trainer, model, optimizer, executor, checkpoint_identity):
        if ((executor is None) != (checkpoint_identity is None) or
                (executor is not None and (not isinstance(executor, ThreadPoolExecutor)
                                            or not callable(checkpoint_identity)))):
            raise ValueError("checkpoint tracing needs a dedicated thread pool and an identity reader")
        self._step = iteration
        self._targets = []
        for method, phase in _METHODS.items():
            if (model is not None and phase == "FORWARD") or (optimizer is not None and phase == "OPTIMIZER"):
                continue
            if hasattr(trainer, method):
                self._targets.append((trainer, method, phase))
        if model is not None:
            self._targets.append((model, "forward", "FORWARD"))
        if optimizer is not None:
            self._targets.append((optimizer, "step", "OPTIMIZER"))
        self._executor, self._identity = executor, checkpoint_identity
        self._stack = None
        self._tasks = 0
        self.errors = 0

    def _gap(self):
        self.errors += 1
        self._step._cb._drop("training_callback_error")

    def _install(self, obj, name, wrapper):
        original = getattr(obj, name)
        if (not callable(original) or inspect.iscoroutinefunction(original)
                or getattr(original, "_etrace_attached", False)):
            raise ValueError("unsupported or already instrumented method")
        owned = name in vars(obj)
        wrapper._etrace_attached = True
        setattr(obj, name, wrapper)

        def undo():
            if getattr(obj, name, None) is not wrapper:
                self._gap()
            elif owned:
                setattr(obj, name, original)
            else:
                delattr(obj, name)

        self._stack.callback(undo)

    def __enter__(self):
        if self._stack or not self._targets:
            raise ValueError("empty or active training hooks")
        self._step._unit(0)
        self._stack = ExitStack()
        try:
            for obj, method, phase in self._targets:
                self._install(obj, method, self._wrap(getattr(obj, method), method, phase))
            if self._executor is not None:
                self._install(self._executor, "submit", self._submit(self._executor.submit))
        except BaseException:
            self.__exit__()
            raise
        return self

    def __exit__(self, *args):
        stack, self._stack = self._stack, None
        stack.close()

    def _wrap(self, original, name, phase):
        signature = inspect.signature(original)

        @wraps(original)
        def observe(*args, **kwargs):
            cb = self._step._cb
            token = cb._submission_begin()
            begin, outcome, result = time.time_ns(), "ERROR", None
            try:
                result = original(*args, **kwargs)
                outcome = "SATISFIED"
                return result
            finally:
                end = time.time_ns()
                scope = cb._submission_end(token)
                try:
                    fields = signature.bind(*args, **kwargs)
                    fields.apply_defaults()
                    with cb._submission(scope if outcome == "SATISFIED" else None):
                        self._record(phase, name, begin, end, fields.arguments, outcome, result)
                except Exception:
                    self._gap()

        return observe

    def _record(self, phase, name, begin, end, fields, outcome, result):
        step = self._step
        if phase in ("OPTIMIZER", "STEP", "GRADIENT_ACCUMULATION"):
            step.phase(phase, begin, end, result=outcome)
            return
        micro = fields.get("microbatch", fields.get("microbatch_id"))
        if micro is None:
            if step._count != 1:
                raise ValueError("missing schedule microbatch")
            micro = 0
        if phase == "MOE_ROUTE":
            if outcome != "SATISFIED":
                raise ValueError("failed router")
            step.route(begin, end, experts=result, microbatch=micro)
        elif phase == "MOE_EXPERT":
            if outcome != "SATISFIED":
                raise ValueError("failed expert")
            step.expert(begin, end, source_rank=fields["source_rank"], expert_id=fields["expert_id"],
                        routed_tokens=fields["routed_tokens"], microbatch=micro)
        else:
            direction = name.removeprefix("recv_").upper() if phase == "PIPELINE_BUBBLE" else None
            step.phase(phase, begin, end, microbatch=micro, direction=direction, result=outcome)

    def _submit(self, submit):
        @wraps(submit)
        def wrapped(fn, /, *args, **kwargs):
            try:
                identity = self._identity(fn, *args, **kwargs)
                if identity is None:
                    return_unobserved = True
                else:
                    return_unobserved = False
                    if self._tasks >= 64:
                        raise BufferError("checkpoint observation capacity")
                    checkpoint_id, resource_id = identity
                    task, write = self._step._checkpoint_writer(lambda: fn(*args, **kwargs),
                                                               checkpoint_id, resource_id)
            except Exception:
                self._gap()
                return_unobserved = True
            if return_unobserved:
                return submit(fn, *args, **kwargs)
            future = submit(write)
            self._tasks += 1
            task = replace(task, future=future)
            original = future.result

            @wraps(original)
            def wait(*a, **kw):
                try:
                    unit = self._step._unit(self._step._count - 1)
                except Exception:
                    self._gap()
                    return original(*a, **kw)
                return self._step._join(unit, task, None, lambda: original(*a, **kw))

            try:
                self._install(future, "result", wait)
            except Exception:
                self._gap()
            return future
        return wrapped
