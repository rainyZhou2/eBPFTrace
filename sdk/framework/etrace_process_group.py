"""Explicit ProcessGroup instrumentation for PyTorch CUDA workloads."""

import ctypes
import hashlib
import os
import secrets
import time
from contextlib import contextmanager

from etrace_flight_recorder import Collective


class ActivitySession:
    """One CUPTI session per process, started before CUDA initialization."""

    def __init__(self, library):
        if not os.path.isabs(library):
            raise ValueError("absolute CUPTI adapter path required")
        self.lib = ctypes.CDLL(library)
        self.lib.etrace_activity_dropped.restype = ctypes.c_uint64
        for name in ("etrace_activity_push", "etrace_activity_pop"):
            getattr(self.lib, name).argtypes = [ctypes.c_uint64]
        self.dropped = 0
        self.shutdown_error = False

    def __enter__(self):
        if self.lib.etrace_activity_start():
            raise RuntimeError("CUPTI unavailable, check SDK configuration or profiler conflict")
        return self

    def __exit__(self, *args):
        self.shutdown_error = self.lib.etrace_activity_stop() != 0
        self.dropped = self.lib.etrace_activity_dropped()

    def enable_uvm(self, seconds=30):
        if not isinstance(seconds, int) or not 1 <= seconds <= 300:
            raise ValueError("UVM duration outside [1, 300] seconds")
        return self.lib.etrace_activity_enable_uvm(seconds) == 0

    @contextmanager
    def prerequisite(self):
        """Wrap only CUDA work required by the next collective on this stream."""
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

    def __init__(self, sender, op, ready, complete, start, external_id, sends, receives):
        self.sender = sender
        self.op = op
        self._markers = [("DEVICE_READY", ready, external_id, sends),
                         ("DEVICE_COMPLETE", complete, None, receives)]
        self._earliest = start

    def poll(self):
        while self._markers:
            phase, marker, external, transfer = self._markers[0]
            before = time.time_ns()
            if not marker.query():
                self._earliest = before
                return False
            end = time.time_ns()
            if end < self._earliest:
                raise RuntimeError("wall clock moved backwards")
            radius = (end - self._earliest + 1) // 2
            outcome = "SATISFIED" if phase == "DEVICE_COMPLETE" else None
            self.sender.emit(self.op, phase, end - radius, outcome=outcome, uncertainty_ns=radius,
                             external_id=external, transfer_id=transfer)
            self._markers.pop(0)
        return True


class ProcessGroupTrace:
    """Use one instance per NCCL process group with a shared, attempt-scoped ID."""

    def __init__(self, sender, group, *, group_uuid, membership_epoch):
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

    def _submit(self, tensor, sequence, name, invoke, external_id, pair=None):
        if not tensor.is_cuda:
            raise ValueError("expected CUDA tensor")
        device = self.cuda.get_device_properties(tensor.device)
        uuid = str(getattr(device, "uuid", "") or "").lower().removeprefix("gpu-").replace("-", "")
        if len(uuid) != 32 or any(c not in "0123456789abcdef" for c in uuid):
            uuid = ""
        members = self.members
        namespace = "torch_pg:all_reduce"
        direction = ""
        sends = receives = None
        if pair:
            src, dst = pair
            members = tuple(sorted(pair))
            direction = f"{src}->{dst}"
            namespace = f"torch_pg:p2p:{src}:{dst}"
            key = f"{self.uuid}:{self.epoch}:{namespace}:{sequence}"
            token = hashlib.sha256(key.encode()).hexdigest()
            if self.rank == src:
                sends = token
            else:
                receives = token
        count = tensor.numel()
        op = Collective(self.uuid, self.epoch, sequence, self.rank, members, name, count,
                        str(tensor.dtype).removeprefix("torch."), tensor.element_size() * count,
                        sequence_namespace=namespace, device_uuid=uuid, direction=direction)
        stream = self.cuda.current_stream(tensor.device)
        ready = self.cuda.Event()
        complete = self.cuda.Event()
        start = time.time_ns()
        self.sender.emit(op, "HOST_ARRIVAL")
        ready.record(stream)
        try:
            invoke()
        except Exception:
            self.sender.emit(op, "ENQUEUED", outcome="ERROR")
            raise
        self.sender.emit(op, "ENQUEUED")
        complete.record(stream)
        return Observation(self.sender, op, ready, complete, start, external_id, sends, receives)

    def all_reduce(self, tensor, *, sequence, external_id=None):
        return self._submit(tensor, sequence, "all_reduce",
                            lambda: self.dist.all_reduce(tensor, group=self.group), external_id)

    def point_to_point(self, tensor, *, sequence, src, dst, external_id=None):
        if src == dst or src not in self.members or dst not in self.members or self.rank not in (src, dst):
            raise ValueError("invalid point-to-point membership")
        if self.rank == src:
            def invoke():
                self.dist.send(tensor, dst=dst, group=self.group)
        else:
            def invoke():
                self.dist.recv(tensor, src=src, group=self.group)
        return self._submit(tensor, sequence, "point_to_point", invoke, external_id, (src, dst))
