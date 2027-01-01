"""Explicit ProcessGroup instrumentation for PyTorch CUDA workloads."""

import ctypes
import hashlib
import os
import secrets
import threading
import time
from collections import OrderedDict
from contextlib import contextmanager

from etrace_flight_recorder import Collective, _number, invocation_fields, invocation_namespace


class ActivitySession:
    """One CUPTI session per process, started before CUDA initialization."""

    @classmethod
    def for_visible_devices(cls, adapters, *, timing_only=False):
        """Select one compatible ABI before loading any adapter into this process."""
        from etrace_cupti_compat import ABIS, select, visible_devices

        driver, devices = visible_devices()
        toolkit = select(driver, devices, adapters)
        session = cls(adapters[toolkit], timing_only=timing_only)
        version = ctypes.c_uint32()
        if session.lib.cuptiGetVersion(ctypes.byref(version)) or version.value != ABIS[toolkit]:
            raise RuntimeError(f"CUPTI {toolkit} runtime ABI mismatch")
        session.toolkit = toolkit
        return session

    def __init__(self, library, *, timing_only=False):
        if type(timing_only) is not bool:
            raise ValueError("timing_only must be a boolean")
        if not os.path.isabs(library):
            raise ValueError("absolute CUPTI adapter path required")
        self.lib = ctypes.CDLL(library)
        self._timing_only = timing_only
        self.toolkit = None
        self.lib.etrace_activity_dropped.restype = ctypes.c_uint64
        for name in ("etrace_activity_push", "etrace_activity_pop"):
            getattr(self.lib, name).argtypes = [ctypes.c_uint64]
        self.dropped = 0
        self.shutdown_error = False

    def __enter__(self):
        if self._timing_only:
            if "ETRACE_COVERAGE_RECEIPT" in os.environ:
                raise RuntimeError("device timing cannot provide a coverage receipt")
            start = getattr(self.lib, "etrace_activity_start_timing_v1", None)
            if start is None:
                raise RuntimeError("CUPTI adapter does not support device timing sessions")
        else:
            start = self.lib.etrace_activity_start
        if start():
            raise RuntimeError("CUPTI unavailable, check SDK configuration or profiler conflict")
        return self

    def __exit__(self, *args):
        self.shutdown_error = self.lib.etrace_activity_stop() != 0
        self.dropped = self.lib.etrace_activity_dropped()

    def enable_uvm(self, seconds=30):
        if self._timing_only:
            raise RuntimeError("UVM requires a full CUPTI session")
        if not isinstance(seconds, int) or not 1 <= seconds <= 300:
            raise ValueError("UVM duration outside [1, 300] seconds")
        return self.lib.etrace_activity_enable_uvm(seconds) == 0

    @contextmanager
    def prerequisite(self):
        """Wrap only CUDA work required by the next collective on this stream."""
        if self._timing_only:
            raise RuntimeError("CUDA correlation requires a full CUPTI session")
        token = secrets.randbits(64) or 1
        if self.lib.etrace_activity_push(token):
            raise RuntimeError("CUPTI correlation push failed")
        try:
            yield token
        finally:
            if self.lib.etrace_activity_pop(token):
                raise RuntimeError("CUPTI correlation stack mismatch")


class Observation:
    """Poll from the owning thread. No implicit CUDA synchronization or polling thread."""

    def __init__(self, sender, op, ready, complete, ready_earliest, complete_earliest, external_id, sends, receives):
        self.sender = sender
        self.op = op
        self._ready_marker = ready
        self._complete_marker = complete
        self._markers = [("DEVICE_READY", ready, external_id, sends),
                         ("DEVICE_COMPLETE", complete, None, receives)]
        self._ready_earliest = ready_earliest
        self._complete_earliest = max(complete_earliest, ready_earliest)

    def poll(self):
        if len(self._markers) == 2 and hasattr(self._ready_marker, "elapsed_time"):
            before = time.time_ns()
            if self._ready_marker.query() and self._complete_marker.query():
                end = time.time_ns()
                if end < self._complete_earliest:
                    raise RuntimeError("wall clock moved backwards")
                gpu_ms = max(0.0, float(self._ready_marker.elapsed_time(self._complete_marker)))
                gpu_ns = int(gpu_ms * 1_000_000)
                tol_ns = gpu_ns // 10_000 + 2_000
                min_gpu_ns = max(0, gpu_ns - tol_ns)
                ready_high = min(end, max(self._ready_earliest, end - min_gpu_ns))
                ready_radius = (ready_high - self._ready_earliest + 1) // 2
                _, _, external, sends = self._markers[0]
                self.sender.emit(self.op, "DEVICE_READY", ready_high - ready_radius,
                                 uncertainty_ns=ready_radius, external_id=external, transfer_id=sends)
                comp_low = min(end, max(self._complete_earliest, self._ready_earliest + min_gpu_ns))
                comp_radius = (end - comp_low + 1) // 2
                _, _, _, receives = self._markers[1]
                self.sender.emit(self.op, "DEVICE_COMPLETE", end - comp_radius, outcome="SATISFIED",
                                 uncertainty_ns=comp_radius, transfer_id=receives)
                self._markers.clear()
                return True
            if not self._ready_marker.query():
                self._ready_earliest = before
                self._complete_earliest = max(self._complete_earliest, before)
                return False

        while self._markers:
            phase, marker, external, transfer = self._markers[0]
            earliest = self._ready_earliest if phase == "DEVICE_READY" else self._complete_earliest
            before = time.time_ns()
            if not marker.query():
                if phase == "DEVICE_READY":
                    self._ready_earliest = before
                self._complete_earliest = max(self._complete_earliest, before)
                return False
            end = time.time_ns()
            if end < earliest:
                raise RuntimeError("wall clock moved backwards")
            radius = (end - earliest + 1) // 2
            outcome = "SATISFIED" if phase == "DEVICE_COMPLETE" else None
            self.sender.emit(self.op, phase, end - radius, outcome=outcome, uncertainty_ns=radius,
                             external_id=external, transfer_id=transfer)
            if phase == "DEVICE_READY":
                self._complete_earliest = max(self._complete_earliest, before)
            self._markers.pop(0)
        return True


class ProcessGroupTrace:
    """Use one instance per NCCL process group with a shared, attempt-scoped ID."""

    def __init__(self, sender, group, *, group_uuid, membership_epoch, nccl_profiler=None, invocation_metadata=None):
        import torch
        self.cuda = torch.cuda
        self.dist = torch.distributed
        if self.dist.get_backend(group) != "nccl":
            raise ValueError("expected NCCL process group")
        self.members = tuple(self.dist.get_process_group_ranks(group))
        self.group = group
        self.rank = self.dist.get_rank()
        self.uuid = group_uuid
        self.epoch = membership_epoch
        self.sender = sender
        if invocation_metadata is not None and not callable(invocation_metadata):
            raise ValueError("expected a collective invocation metadata reader")
        self._metadata = invocation_metadata
        self._retry_lock = threading.Lock()
        self._failed = OrderedDict()
        self._profiler = None
        if nccl_profiler is not None:
            if not os.path.isabs(nccl_profiler):
                raise ValueError("absolute path to the loaded NCCL profiler required")
            self._profiler = self._load_profiler(nccl_profiler)

    @staticmethod
    def _load_profiler(path):
        profiler = ctypes.CDLL(path, mode=os.RTLD_NOLOAD)
        profiler.etrace_nccl_operation_begin.argtypes = [ctypes.c_uint64, ctypes.c_uint32]
        profiler.etrace_nccl_operation_end.argtypes = [ctypes.c_uint64]
        return profiler

    def _bridge(self):
        if self._profiler is None:
            path = os.environ.get("NCCL_PROFILER_PLUGIN", "")
            if not os.path.isabs(path) or (self.uuid, self.epoch, "RANK_GLOBAL") not in getattr(self.sender, "_groups", {}):
                return None
            try:
                self._profiler = self._load_profiler(path)
            except (AttributeError, OSError):
                return None
        return secrets.randbits(64) or 1

    def _retry(self, key, descriptor, metadata, attempt):
        with self._retry_lock:
            previous = self._failed.get(key)
            if not previous:
                return attempt
            if previous[0] != descriptor:
                raise ValueError("retry operation changed")
            if "attempt" in metadata or "retry_generation" in metadata:
                if attempt <= previous[1]:
                    raise ValueError("stale collective retry")
                return attempt
            return _number(previous[1] + 1, 32)

    def _new_event(self):
        try:
            return self.cuda.Event(enable_timing=True)
        except TypeError:
            return self.cuda.Event()

    def _submit(self, tensor, sequence, name, invoke, external_id, pair=None, root=None, count_override=None, attempt=None, channel=None, segment=None):
        if not tensor.is_cuda:
            raise ValueError("expected CUDA tensor")
        device = self.cuda.get_device_properties(tensor.device)
        uuid = str(getattr(device, "uuid", "") or "").lower().removeprefix("gpu-").removeprefix("mig-").replace("-", "")
        if len(uuid) != 32 or any(c not in "0123456789abcdef" for c in uuid):
            uuid = ""
        supplied = self._metadata(name, sequence) if self._metadata else {}
        if not isinstance(supplied, dict):
            raise ValueError("invalid collective invocation metadata")
        metadata = {key: _number(supplied[key], 32) for key in ("attempt", "retry_generation", "channel", "segment")
                    if key in supplied}
        for field, value in (("attempt", attempt), ("channel", channel), ("segment", segment)):
            if value is not None:
                if field in metadata and metadata[field] != value:
                    raise ValueError("conflicting collective invocation identity")
                metadata[field] = value
        attempt, channel, segment = invocation_fields(metadata)
        count = tensor.numel() if count_override is None else count_override
        retry_key = (name, _number(sequence), pair, channel, segment)
        descriptor = (uuid, count, str(tensor.dtype), tensor.element_size(), root)
        attempt = self._retry(retry_key, descriptor, metadata, attempt)
        members = self.members
        namespace = invocation_namespace(f"torch_pg:{name}", channel, segment)
        direction = ""
        sends = receives = None
        if pair:
            src, dst = pair
            members = tuple(sorted(pair))
            direction = f"{src}->{dst}"
            namespace = f"torch_pg:p2p:{src}:{dst}"
            key = f"{self.uuid}:{self.epoch}:{namespace}:{sequence}"
            if attempt or channel is not None or segment is not None:
                key += f":{attempt}:{channel}:{segment}"
            token = hashlib.sha256(key.encode()).hexdigest()
            if self.rank == src:
                sends = token
            else:
                receives = token
        bridge = self._bridge()
        op = Collective(self.uuid, self.epoch, sequence, self.rank, members, name, count,
                        str(tensor.dtype).removeprefix("torch."), tensor.element_size() * count,
                        sequence_namespace=namespace, root=root, device_uuid=uuid, direction=direction, attempt=attempt,
                        channel=channel, segment=segment, bridge_id=str(bridge) if bridge else "")
        stream = self.cuda.current_stream(tensor.device)
        ready = self._new_event()
        complete = self._new_event()
        self.sender.emit(op, "HOST_ARRIVAL")
        ready_earliest = time.time_ns()
        ready.record(stream)
        active = bridge and self._profiler.etrace_nccl_operation_begin(bridge, attempt) == 0
        if bridge and not active:
            self.sender.invalid += 1
        try:
            try:
                invoke()
            finally:
                if active and self._profiler.etrace_nccl_operation_end(bridge):
                    self.sender.invalid += 1
        except Exception:
            with self._retry_lock:
                self._failed[retry_key] = descriptor, attempt
                self._failed.move_to_end(retry_key)
                if len(self._failed) > 4096:
                    self._failed.popitem(last=False)
            self.sender.emit(op, "ENQUEUED", outcome="ERROR")
            raise
        with self._retry_lock:
            self._failed.pop(retry_key, None)
        complete_earliest = time.time_ns()
        self.sender.emit(op, "ENQUEUED")
        complete.record(stream)
        return Observation(self.sender, op, ready, complete, ready_earliest, complete_earliest,
                           external_id, sends, receives)

    def all_reduce(self, tensor, *, sequence, external_id=None,
                   attempt=None, channel=None, segment=None):
        return self._submit(tensor, sequence, "all_reduce",
                            lambda: self.dist.all_reduce(tensor, group=self.group), external_id,
                            attempt=attempt, channel=channel, segment=segment)

    def broadcast(self, tensor, *, src, sequence, external_id=None,
                  attempt=None, channel=None, segment=None):
        if src not in self.members:
            raise ValueError("broadcast root outside group")
        return self._submit(tensor, sequence, "broadcast",
                            lambda: self.dist.broadcast(tensor, src=src, group=self.group),
                            external_id, root=src, attempt=attempt, channel=channel, segment=segment)

    def reduce(self, tensor, *, dst, sequence, external_id=None,
               attempt=None, channel=None, segment=None):
        if dst not in self.members:
            raise ValueError("reduce root outside group")
        return self._submit(tensor, sequence, "reduce",
                            lambda: self.dist.reduce(tensor, dst=dst, group=self.group),
                            external_id, root=dst, attempt=attempt, channel=channel, segment=segment)

    def all_gather_into_tensor(self, output_tensor, input_tensor, *, sequence, external_id=None,
                               attempt=None, channel=None, segment=None):
        return self._submit(input_tensor, sequence, "all_gather",
                            lambda: self.dist.all_gather_into_tensor(output_tensor, input_tensor, group=self.group),
                            external_id, attempt=attempt, channel=channel, segment=segment)

    def reduce_scatter_tensor(self, output_tensor, input_tensor, *, sequence, external_id=None,
                              attempt=None, channel=None, segment=None):
        return self._submit(output_tensor, sequence, "reduce_scatter",
                            lambda: self.dist.reduce_scatter_tensor(output_tensor, input_tensor, group=self.group),
                            external_id, attempt=attempt, channel=channel, segment=segment)

    def point_to_point(self, tensor, *, sequence, src, dst, external_id=None, attempt=None, channel=None, segment=None):
        if src == dst or src not in self.members or dst not in self.members or self.rank not in (src, dst):
            raise ValueError("invalid point-to-point membership")
        if self.rank == src:
            def invoke():
                self.dist.send(tensor, dst=dst, group=self.group)
        else:
            def invoke():
                self.dist.recv(tensor, src=src, group=self.group)
        return self._submit(tensor, sequence, "point_to_point", invoke, external_id, (src, dst),
                            attempt=attempt, channel=channel, segment=segment)
