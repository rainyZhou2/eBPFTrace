"""Bounded, single-job CUDA workloads. Timing via CUDA events, CPU intervals separately."""

import contextlib
import ctypes as C
import json
import os
import select
import statistics
import sys
import time
from pathlib import Path

from collectives import call, info

P = C.c_void_p
SIZE = 16 << 20
BASE = Path(__file__).resolve().parent


def emit(**data):
    print(json.dumps(dict(when_ns=time.time_ns(), pid=os.getpid(), **data)), flush=True)


def runtime():
    return C.CDLL("libcudart.so.12", mode=C.RTLD_GLOBAL)


def events(rt, stack):
    pair = [P(), P()]
    for event in pair:
        call(rt.cudaEventCreate, C.byref(event))
        stack.callback(call, rt.cudaEventDestroy, event)
    return tuple(pair)


def timing(rt, pair):
    ms = C.c_float()
    call(rt.cudaEventSynchronize, pair[1])
    call(rt.cudaEventElapsedTime, C.byref(ms), *pair)
    return ms.value * 1000000


def allocate(rt, stack, host=False):
    p = P()
    if host:
        call(rt.cudaMallocHost, C.byref(p), C.c_size_t(SIZE))
        stack.callback(call, rt.cudaFreeHost, p)
    else:
        call(rt.cudaMalloc, C.byref(p), C.c_size_t(SIZE))
        stack.callback(call, rt.cudaFree, p)
    return p


def peer():
    rt = runtime()
    n = info(rt, "cudaGetDeviceCount")
    if n != 8:
        raise RuntimeError("expected eight GPUs")
    for src in range(n):
        for dst in range(n):
            if src == dst:
                continue
            value = C.c_int()
            call(rt.cudaDeviceCanAccessPeer, C.byref(value), src, dst)
            if not value.value:
                emit(src=src, dst=dst, access=False, status="UNSUPPORTED")
                continue
            with contextlib.ExitStack() as stack:
                call(rt.cudaSetDevice, dst)
                finish = allocate(rt, stack)
                stack.callback(call, rt.cudaSetDevice, dst)
                call(rt.cudaSetDevice, src)
                start = allocate(rt, stack)
                call(rt.cudaMemset, start, src + 1, SIZE)
                call(rt.cudaDeviceSynchronize)
                call(rt.cudaDeviceEnablePeerAccess, dst, 0)
                stack.callback(call, rt.cudaDeviceDisablePeerAccess, dst)
                pair = events(rt, stack)
                for size in (4, SIZE):
                    samples = []
                    for _ in range(13):
                        call(rt.cudaEventRecord, pair[0], None)
                        call(rt.cudaMemcpyPeerAsync, finish, dst, start, src, C.c_size_t(size), None)
                        call(rt.cudaEventRecord, pair[1], None)
                        samples.append(timing(rt, pair))
                    with contextlib.ExitStack() as scope:
                        call(rt.cudaSetDevice, dst)
                        scope.callback(call, rt.cudaSetDevice, src)
                        got = C.create_string_buffer(size)
                        call(rt.cudaMemcpy, got, finish, C.c_size_t(size), 2)
                        if got.raw != bytes([src + 1]) * size:
                            raise RuntimeError("peer integrity")
                    emit(
                        src=src,
                        dst=dst,
                        access=True,
                        bytes=size,
                        ns=samples[2:],
                        median_ns=statistics.median(samples[2:]),
                        status="PASS",
                    )


def stress_steps(control):
    deadline = time.monotonic() + 25
    for i in range(16384):
        if select.select([control], [], [], 0)[0]:
            if control.read(1):
                raise ValueError("unexpected stress control data")
            return
        if time.monotonic() >= deadline:
            raise TimeoutError("stress deadline")
        yield i
    raise RuntimeError("stress step budget exhausted")


def workload(mode, *, iterations=38, stop_pipe=None):
    if stop_pipe is not None and mode != "stress":
        raise ValueError("control pipe is only valid for stress")
    rt = runtime()
    lib = C.CDLL(str(BASE / "kernel.so"))
    call(rt.cudaSetDevice, 0)
    with contextlib.ExitStack() as stack:
        a, b = allocate(rt, stack), allocate(rt, stack)
        h = allocate(rt, stack, True)
        C.memset(h, 0, SIZE)
        s1, s2 = P(), P()
        for s in (s1, s2):
            call(rt.cudaStreamCreateWithFlags, C.byref(s), 1)
            stack.callback(call, rt.cudaStreamDestroy, s)
        pairs = {k: events(rt, stack) for k in ("h2d", "d2d", "compute", "d2h")}
        count = iterations if mode != "stress" else 350
        for i in range(count) if stop_pipe is None else stress_steps(stop_pipe):
            slow = mode == "faults" and 12 <= i < 17
            host_start = time.time_ns()
            launch = None
            for k, args, stream in [
                ("h2d", (a, h, 1), s1),
                ("d2d", (b, a, 3), s1),
                ("compute", None, s2),
                ("d2h", (h, b, 2), s2),
            ]:
                if k == "compute":
                    call(rt.cudaStreamWaitEvent, s2, pairs["d2d"][1], 0)
                first, last = pairs[k]
                call(rt.cudaEventRecord, first, stream)
                if args:
                    dest, src, kind = args
                    call(rt.cudaMemcpyAsync, dest, src, C.c_size_t(SIZE), kind, stream)
                else:
                    launch = time.time_ns()
                    call(
                        lib.enqueue_fused,
                        b,
                        C.c_size_t(SIZE // 4),
                        8192 if slow or mode == "stress" else 512,
                        stream,
                    )
                    launch_return = time.time_ns()
                call(rt.cudaEventRecord, last, stream)
            wait_start = time.time_ns()
            if i % 2:
                call(rt.cudaStreamSynchronize, s2)
            else:
                call(rt.cudaEventSynchronize, pairs["d2h"][1])
            end = time.time_ns()
            value = C.cast(h, C.POINTER(C.c_float))[0]
            if not 0 < value <= 1.001:
                raise RuntimeError("unexpected output")
            emit(
                i=i,
                mode=mode,
                warmup=i < 6,
                slow=slow,
                start_ns=host_start,
                end_ns=end,
                host_wait_ns=end - wait_start,
                launch_host_ns=launch_return - launch,
                launch_ns=launch,
                host_elapsed_ns=end - host_start,
                gpu_ns={k: timing(rt, p) for k, p in pairs.items()},
                cpu=sorted(os.sched_getaffinity(0)),
                value=value,
            )
        # The last per-stream fence does not close a context-wide coverage interval.
        # Keep this final fence outside all timed steps, including on the control arm.
        call(rt.cudaDeviceSynchronize)
        if mode == "faults":
            free, total = C.c_size_t(), C.c_size_t()
            call(rt.cudaMemGetInfo, C.byref(free), C.byref(total))
            requested = total.value + SIZE
            p = P()
            # Oversize request fails without filling the device or affecting another process.
            begin = time.time_ns()
            status = rt.cudaMalloc(C.byref(p), C.c_size_t(requested))
            if status == 0:
                call(rt.cudaFree, p)
                raise RuntimeError("oversize allocation succeeded")
            if status != 2:
                raise RuntimeError(("unexpected allocation status", status))
            rt.cudaGetLastError()
            with contextlib.ExitStack() as check:
                allocate(rt, check)
            emit(
                kind="oom",
                start_ns=begin,
                status=status,
                requested=requested,
                total=total.value,
                recovered=True,
            )


if __name__ == "__main__":
    mode = sys.argv[1]
    if mode == "peer":
        peer()
    elif mode == "stress" and sys.argv[2:] == ["--until-eof"]:
        workload(mode, stop_pipe=sys.stdin.buffer)
    elif mode in ("control", "faults", "stress", "trace", "timing"):
        if mode in ("trace", "faults", "timing"):
            from observe import record

            with record(0, 1, timing_only=mode == "timing"):
                workload(mode)
        else:
            workload(mode)
    else:
        raise ValueError(mode)
