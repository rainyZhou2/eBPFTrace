# SPDX-License-Identifier: Apache-2.0
"""Run one rank of a serial two-host Ring/Simple experiment on an isolated GPU."""

from contextlib import ExitStack
import ctypes as C
import hashlib
import json
import os
from pathlib import Path
import socket
import struct
import sys
import time

from collectives import UID, call, info, send, smi
from control import geometry, network_options
from observe import record

COUNT = 1 << 20
CHANNELS = 2
WORDS = 16 + 4096 * 12
ROOT = Path(__file__).resolve().parents[1]


def schedule(world):
    yield "warmup", -1
    for i in range(6):
        yield "control", -1
        late = (world - 1) * (i % 2)
        yield "late" + str(late), late
        yield "recovery", -1


def sample(nccl, nonce, stream, version):
    data = (C.c_uint64 * WORDS)()
    call(nccl.ncclEtraceWaitEnd, C.c_uint64(nonce), stream, data, C.c_size_t(WORDS))
    if data[0] != version:
        raise ValueError("unexpected protocol observer version")
    rows = min(data[2], 4096)
    return dict(header=data[:16], records=[data[k : k + 12] for k in range(16, 16 + rows * 12, 12)])


def digest(path):
    h = hashlib.sha256()
    with path.open("rb") as src:
        while block := src.read(1 << 20):
            h.update(block)
    return h.hexdigest()


def measure(cuda, nccl, comm, stream, events, buffers, ident, start, output, version):
    src, dst = buffers
    begin, end = events
    world = ident["nranks"]
    for seq, (case, late) in enumerate(schedule(world)):
        rank = ident["rank"]
        deadline = start + (0 if not seq else 2_000_000_000 + (seq - 1) * 600_000_000)
        injected = 250_000_000 if rank == late else 0
        nonce = int.from_bytes(hashlib.sha256(f"{ident['comm_digest']}-{seq}".encode()).digest()[:8], "big")
        value = seq * world + rank + 1
        payload = struct.pack("<f", value) * COUNT
        expected = struct.pack("<f", seq * world**2 + world * (world + 1) // 2) * COUNT
        call(cuda.cudaMemcpy, src, payload, len(payload), 1)
        call(cuda.cudaMemset, dst, 255, len(expected))
        call(cuda.cudaDeviceSynchronize)
        if ident["variant"] == "measured":
            call(nccl.ncclEtraceWaitBegin, C.c_uint64(nonce), stream)
        if deadline <= time.time_ns():
            raise TimeoutError(f"missed slot {seq}")
        time.sleep(max(0, deadline + injected - time.time_ns()) / 1e9)
        arrival = time.time_ns()
        call(cuda.cudaEventRecord, begin, stream)
        before = time.monotonic_ns()
        call(nccl.ncclAllReduce, src, dst, C.c_size_t(COUNT), 7, 0, comm, stream)
        submitted = time.monotonic_ns()
        call(cuda.cudaEventRecord, end, stream)
        call(cuda.cudaStreamSynchronize, stream)
        finished = time.monotonic_ns()
        probe = sample(nccl, nonce, stream, version) if ident["variant"] == "measured" else None
        elapsed = C.c_float()
        call(cuda.cudaEventElapsedTime, C.byref(elapsed), begin, end)
        got = C.create_string_buffer(len(expected))
        call(cuda.cudaMemcpy, got, dst, len(expected), 2)
        row = dict(
            **ident,
            seq=seq,
            case=case,
            nonce=nonce,
            start_ns=deadline,
            injected_ns=injected,
            arrival_ns=arrival,
            host_elapsed_ns=finished - before,
            host_api_ns=submitted - before,
            host_sync_ns=finished - submitted,
            cuda_elapsed_ns=round(elapsed.value * 1_000_000),
            verified=got.raw == expected,
            output_sha256=hashlib.sha256(got.raw).hexdigest(),
            expected_sha256=hashlib.sha256(expected).hexdigest(),
            probe=probe,
        )
        output.write(json.dumps(row, allow_nan=False, separators=(",", ":")) + "\n")
        output.flush()
        if not row["verified"]:
            raise ValueError("incorrect reduction result")
    os.fsync(output.fileno())


def run(rank, job):
    variant, world = geometry(job)
    path = ROOT / job
    if world > 2:
        path /= str(rank)
    if not 0 <= rank < world or Path.cwd() != path:
        raise ValueError("invalid job scope")
    duplex = os.environ.get("ETRACE_WAIT_DUPLEX", "0")
    if duplex not in ("0", "1") or (duplex == "1" and variant != "measured"):
        raise ValueError("unsupported observation mode")
    tree = "duplex" if duplex == "1" else variant
    base = Path("/usr/local/nccl_cuda_12.8/lib") if variant == "vendor" else ROOT / tree / "build/lib"
    lib = (base / "libnccl.so.2").resolve(strict=True)
    devices = smi("gpu=uuid")
    if len(set(devices)) != 8:
        raise RuntimeError("require eight distinct GPUs")
    network = os.environ.get("ETRACE_WAIT_ERDMA", "0")
    os.environ.update(
        TEST_JOB=job,
        CUDA_VISIBLE_DEVICES=devices[rank % (world // 2)],
        NCCL_SOCKET_IFNAME="=eth0",
        NCCL_DEBUG="INFO",
        NCCL_DEBUG_SUBSYS="INIT,NET,COLL,GRAPH,TUNING",
        NCCL_DEBUG_FILE=str(Path.cwd() / "nccl.log"),
        NCCL_ALGO="Ring",
        NCCL_PROTO="Simple",
        NCCL_MIN_CTAS=str(CHANNELS),
        NCCL_MAX_CTAS=str(CHANNELS),
        NCCL_NVLS_ENABLE="0",
        NCCL_RUNTIME_CONNECT="0",
        **network_options(network),
    )
    with record(rank, world), ExitStack() as cleanup:
        cuda = C.CDLL("libcudart.so.12", mode=C.RTLD_GLOBAL)
        nccl = C.CDLL(str(lib))
        if info(nccl, "ncclGetVersion") != 22903:
            raise RuntimeError("unexpected NCCL version")
        uid = UID()
        if rank == 0:
            call(nccl.ncclGetUniqueId, C.byref(uid))
        send(uid=bytes(uid).hex(), rank=rank)
        token = bytes.fromhex(input().strip())
        if len(token) != 128 or (not rank and bytes(uid) != token):
            raise ValueError("UID mismatch")
        comm, stream, src, dst, begin, end = [C.c_void_p() for _ in range(6)]
        call(cuda.cudaSetDevice, 0)
        call(cuda.cudaStreamCreate, C.byref(stream))
        cleanup.callback(call, cuda.cudaStreamDestroy, stream)
        for event in (begin, end):
            call(cuda.cudaEventCreate, C.byref(event))
            cleanup.callback(call, cuda.cudaEventDestroy, event)
        for ptr in (src, dst):
            call(cuda.cudaMalloc, C.byref(ptr), COUNT * 4)
            cleanup.callback(call, cuda.cudaFree, ptr)
        call(nccl.ncclCommInitRank, C.byref(comm), world, UID.from_buffer_copy(token), rank)
        cleanup.callback(call, nccl.ncclCommDestroy, comm)
        if info(nccl, "ncclCommCount", comm) != world or info(nccl, "ncclCommUserRank", comm) != rank:
            raise RuntimeError("rank mismatch")
        ident = dict(
            job=job,
            variant=variant,
            rank=rank,
            nranks=world,
            gpu=devices[rank % (world // 2)],
            host=socket.gethostname(),
            pid=os.getpid(),
            comm_digest=hashlib.sha256(token).hexdigest(),
            library_sha256=digest(lib),
            nccl=22903,
            count=COUNT,
            channels=CHANNELS,
        )
        if network == "1":
            ident["transport"] = "erdma"
        send(ready=True, **ident)
        start = int(input())
        if not 0 < start - time.time_ns() < 15_000_000_000:
            raise TimeoutError("invalid start")
        with Path("operations.jsonl").open("x") as out:
            measure(cuda, nccl, comm, stream, (begin, end), (src, dst), ident, start, out, 1 + int(duplex))
        call(cuda.cudaDeviceSynchronize)
    send(done=True, rank=rank)


if __name__ == "__main__":
    run(int(sys.argv[1]), sys.argv[2])
