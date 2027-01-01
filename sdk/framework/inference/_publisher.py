# SPDX-License-Identifier: Apache-2.0
"""Bounded hand-off for opt-in workload callbacks using EventSender's datagram transport."""

from collections import deque
from contextlib import contextmanager
from contextvars import ContextVar
import os
import re
import threading
import time

from etrace_capabilities import supports
from etrace_flight_recorder import _identity, _number
from ._activity import open_activity

_DELIVERY_RETRY_MS = 25


def label(value):
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9._:/+-]{1,64}", value):
        raise ValueError("expected a bounded opaque identifier")
    return value


def boundary(ref):
    if ref is None:
        return {}
    if not isinstance(ref, tuple) or len(ref) != 2:
        raise ValueError("invalid boundary reference")
    source, sequence = ref
    return dict(boundary_ref=dict(source_instance=label(source), sequence=str(_number(sequence, minimum=1))))


def dependencies(operation_id, requires):
    result = {} if operation_id is None else dict(operation_id=label(operation_id))
    if not isinstance(requires, (tuple, list)) or len(requires) > 64:
        raise ValueError("invalid dependency count")
    if requires:
        names = [label(value) for value in requires]
        if operation_id in names or len(set(names)) != len(names):
            raise ValueError("duplicate or recursive workload operation")
        result["required_operations"] = names
    return result


class WorkloadCallbacks:
    def __init__(self, sender, kind, *, run_key, engine_epoch, engine_version, measurement_scope,
                 contract_revision=None, queue_capacity=1024):
        if contract_revision is None:
            contract_revision = int(supports(35, sender.path) and (kind == "training" or supports(37, sender.path)))
        if type(contract_revision) is not int or contract_revision not in (0, 1):
            raise ValueError("unsupported workload contract")
        if type(queue_capacity) is not int or not 1 <= queue_capacity <= 16384:
            raise ValueError("invalid queue capacity")
        self._sender = sender
        self._kind = kind
        self._run = dict(run_key=label(run_key), engine_epoch=str(_number(engine_epoch, minimum=1)),
                         engine_version=label(engine_version))
        self._scope = label(measurement_scope)
        self._revision = contract_revision
        self._owner = os.getpid()
        self._cuda = ContextVar("etrace_cuda_scope", default=None)
        self._observed = ContextVar("etrace_observed_submission", default=None)
        self._activity = open_activity() if self._revision and getattr(sender, "_devices", None) else None
        self._pending = deque(maxlen=queue_capacity)
        self._queued_members = 0
        self._ready = threading.Condition()
        self._closed = False
        self._gaps = {}
        self._reported = 0
        self.dropped = 0
        self.delivery_errors = 0
        self._backpressured = False
        self.unsupported_contract = 0
        self._worker = threading.Thread(target=self._deliver, name="etrace-workload", daemon=True)
        self._worker.start()

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()

    def _check_owner(self):
        if self._owner != os.getpid():
            raise RuntimeError("create new workload callbacks after fork")
        if self._closed:
            raise RuntimeError("workload callbacks closed")

    def close(self, timeout=5.0):
        if type(timeout) not in (float, int) or not 0 < timeout <= 300:
            raise ValueError("invalid shutdown timeout")
        if self._owner != os.getpid():
            raise RuntimeError("cannot close inherited workload callbacks")
        with self._ready:
            self._closed = True
            self._ready.notify()
        self._worker.join(timeout)
        if self._worker.is_alive():
            raise TimeoutError("workload delivery did not quiesce")

    def manifest(self):
        return dict(self._run, workload_kind=self._kind, measurement_scope=self._scope,
                    contract_revision=self._revision, callback_version=1, clock_domain="unix")

    def _stamp(self, ns):
        if _number(ns, 63, 1) + self._sender.error >= 1 << 63:
            raise ValueError("timestamp outside clock bounds")
        return dict(domain="unix", raw_ns=str(ns), normalized_ns=str(ns),
                    uncertainty_ns=str(self._sender.error), calibration_epoch="1")

    def _resources(self, device_uuid, session, context, stream, generation):
        host = self._sender.host
        device = self._sender._devices.get(_identity("gpu", label(device_uuid), 0, host)["opaque_id"])
        if not device or _number(stream, 32) == 0xffffffff:
            raise ValueError("unregistered CUDA device or stream")
        key = f"{label(session)}:{_number(context, 32, 1)}"
        return [dict(device), _identity("cuda_context", key, 1, host),
                _identity("cuda_stream", f"{key}:{stream}", _number(generation, minimum=1), host)]

    def _submission_begin(self):
        if self._activity and self._owner == os.getpid() and not self._closed:
            try:
                return self._activity.begin()
            except Exception:
                self._drop("cuda_submission_unavailable")

    def _submission_end(self, token):
        if token:
            try:
                observed = self._activity.end(token)
                if observed is not None:
                    return self._resources(*observed)
            except Exception:
                self._drop("cuda_submission_unavailable")

    @contextmanager
    def _submission(self, resources):
        token = self._observed.set(resources)
        try:
            yield
        finally:
            self._observed.reset(token)

    @contextmanager
    def cuda_scope(self, *, device_uuid, session, context, stream, generation, valid_from_ns, valid_until_ns):
        """Bind callbacks to a registered UUID and a CUPTI stream incarnation over a half-open interval."""
        self._check_owner()
        begin = _number(valid_from_ns, 63, 1)
        end = _number(valid_until_ns, 63, begin + 1)
        resources = self._resources(device_uuid, session, context, stream, generation)
        token = self._cuda.set((begin, end, resources))
        try:
            yield
        finally:
            self._cuda.reset(token)

    def _event(self, begin, **payload):
        binding = self._cuda.get()
        observed = self._observed.get()
        if observed and "gap" not in payload:
            payload["resources"] = observed
        if binding and "gap" not in payload:
            start, stop, resources = binding
            phase = payload.get("workload_phase") or payload["batch_membership"]
            finish = int(phase["end"]["raw_ns"])
            if observed and observed != resources:
                payload.pop("resources")
                self._drop("cuda_submission_conflict")
            elif begin - self._sender.error >= start and finish + self._sender.error < stop:
                payload["resources"] = resources
            else:
                self._drop("cuda_scope_outside_lifetime")
        return dict(schema_version=1, job_id=self._sender.job, host_id=self._sender.host,
                    provider="etrace-workload", contract_revision=self._revision,
                    stamp=self._stamp(begin), **payload)

    def _drop(self, reason):
        with self._ready:
            self.dropped += 1
            if self._revision and not self._closed:
                self._gaps[reason] = self._gaps.get(reason, 0) + 1
                self._ready.notify()

    def _enqueue(self, event, latency=None):
        self._check_owner()
        if not self._revision:
            self.unsupported_contract += 1
            if latency is None:
                return
        members = len(event.get("batch_membership", {}).get("members", ()))
        if len(self._pending) == self._pending.maxlen or self._queued_members + members > 16384:
            self._drop("workload_queue_overflow")
            return
        self._queued_members += members
        self._pending.append((event if self._revision else None, latency, members))
        self._ready.notify()

    def _phase_event(self, member, phase, begin, end, result, details):
        if (result not in ("SATISFIED", "ERROR", "TIMED_OUT", "CANCELLED")
                or _number(begin, 63, 1) > _number(end, 63, 1)):
            raise ValueError("invalid phase result or interval")
        body = dict(self._run, **member, workload_kind=self._kind, measurement_scope=self._scope,
                    phase=phase, end=self._stamp(end), result=result, **details)
        return self._event(begin, workload_phase=body)

    def _phase(self, member, phase, begin, end, *, result="SATISFIED", latency=None, **details):
        self._enqueue(self._phase_event(member, phase, begin, end, result, details), latency)

    def _publish(self, send, *args):
        # Only the background worker waits. Once a budget is exhausted, probe once
        # per item until the socket recovers instead of stalling the entire queue.
        try:
            delivered = send(*args) if self._backpressured else send(
                *args, allow_yield=True, retry_budget_ms=_DELIVERY_RETRY_MS)
        except (ValueError, RuntimeError, OSError, TypeError, OverflowError):
            delivered = False
        self._backpressured = not delivered
        if not delivered:
            self.delivery_errors += 1

    def _deliver(self):
        while True:
            with self._ready:
                self._ready.wait_for(lambda: self._closed or self._pending or self._gaps)
                if self._pending:
                    event, latency, members = self._pending.popleft()
                    self._queued_members -= members
                elif not self._gaps:
                    return
                else:
                    event, latency = None, None
                gap = None
                if self._gaps:
                    reason = next(iter(self._gaps))
                    count = self._gaps.pop(reason)
                    gap = dict(first_missing=str(self._reported + 1), last_missing=str(self._reported + count),
                               reason=reason)
                    self._reported += count
            if gap:
                try:
                    gap_event = self._event(time.time_ns(), gap=gap)
                except (ValueError, OverflowError):
                    self.delivery_errors += 1
                else:
                    self._publish(self._sender._send, gap_event)
            if event:
                self._publish(self._sender._send, event)
            if latency:
                self._publish(self._sender.emit_latency, *latency)
