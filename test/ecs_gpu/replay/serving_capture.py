# SPDX-License-Identifier: Apache-2.0
"""Opt-in, short, instance-local scheduler observation on an isolated serving replica."""

from contextlib import contextmanager
from importlib.metadata import version
import json
import re

from facts import capture
from inference import SchedulerCallbacks


@contextmanager
def observe_replica(scheduler, out, *, engine, model, revision, epoch, clock_error_ns, request_identity):
    """Attach before admission and drain requests before exit on the scheduler's own thread."""
    if (
        not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}", out.name)
        or not re.fullmatch(r"[a-zA-Z0-9._/-]{1,128}", model)
        or not re.fullmatch(r"[a-f0-9]{40}", revision)
        or engine not in ("sglang", "vllm")
        or not callable(request_identity)
        or type(clock_error_ns) is not int
        or not 1 <= clock_error_ns <= 1_000_000_000
    ):
        raise ValueError("invalid scheduler capture options")
    installed = version(engine)
    out.mkdir(mode=0o700)

    def callbacks(sender):
        return SchedulerCallbacks(
            sender, engine, run_key=out.name, engine_version=installed, engine_epoch=epoch
        )

    def opaque_id(native_id):
        key, attempt = request_identity(native_id)
        if not isinstance(key, str) or not re.fullmatch("[a-f0-9]{32}", key):
            raise ValueError("missing gateway trace identity")
        return key, attempt, "main"

    with capture(out, installed, epoch, clock_error_ns, callback=callbacks) as (cb, delivery):
        with cb.attach(scheduler, request_identity=opaque_id) as hooks:
            yield
    delivery["hook_errors"] = hooks.errors
    result = dict(
        mode="scheduler-v1",
        job=out.name,
        engine=engine,
        engine_version=installed,
        model=model,
        revision=revision,
        engine_epoch=epoch,
        clock_error_ns=clock_error_ns,
        delivery=delivery,
    )
    with (out / "result.json").open("x") as stream:
        json.dump(result, stream, allow_nan=False, sort_keys=True)
    if any(delivery.values()):
        raise RuntimeError("incomplete scheduler capture")
