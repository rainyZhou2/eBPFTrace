"""One NCCL communicator, one GPU per rank. A controller distributes a unique ID, never payloads."""

import ctypes as C
import hashlib
import json
import os
import select
import socket
import struct
import subprocess
import sys
import time
from pathlib import Path


class UID(C.Structure):
    _fields_ = [("data", C.c_ubyte * 128)]


def call(func, *args):
    status = func(*args)
    if status:
        raise RuntimeError((func.__name__, status))


def info(lib, fn, *args):
    value = C.c_int()
    call(getattr(lib, fn), *args, C.byref(value))
    return value.value


def smi(query):
    return (
        subprocess.check_output(
            ["nvidia-smi", "--query-" + query, "--format=csv,noheader,nounits"], text=True, timeout=10
        )
        .strip()
        .splitlines()
    )


def send(**row):
    print(json.dumps(row), flush=True)


def host():
    idx, width = map(int, sys.argv[1:3])
    if idx not in range(2) or width not in (2, 4, 8):
        raise ValueError("Invalid geometry")
    gpus = smi("gpu=uuid")[:width]
    if len(gpus) != width or any(line.split(",")[0] in gpus for line in smi("compute-apps=gpu_uuid,pid")):
        raise RuntimeError("occupied GPU or mismatched allocation")
    if not idx:
        nccl = C.CDLL("libnccl.so.2")
        uid = UID()
        call(nccl.ncclGetUniqueId, C.byref(uid))
        send(uid=bytes(uid).hex())
    else:
        send(ready=True)
    token = input().strip()
    if len(bytes.fromhex(token)) != 128:
        raise ValueError("UID")
    procs = {}
    try:
        for local, gpu in enumerate(gpus):
            rank = idx * width + local
            log = Path(str(rank))
            log.mkdir(mode=0o700)
            runner = [sys.executable]
            if os.environ.get("CAPTURE") == "1":
                rt = Path(__file__).resolve().parent / "rt"
                runner = [
                    str(rt / "ld-linux-x86-64.so.2"),
                    "--library-path",
                    str(rt) + ":" + os.environ["LD_LIBRARY_PATH"],
                    "/usr/bin/python3",
                ]
            proc = subprocess.Popen(
                runner + ["-u", str(Path(__file__).resolve()), "rank", str(rank), str(2 * width)],
                cwd=log,
                env={
                    **os.environ,
                    "CUDA_VISIBLE_DEVICES": gpu,
                    "NCCL_DEBUG_FILE": str(log.resolve() / "nccl.log"),
                },
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=(log / "stderr").open("xb"),
                text=True,
            )
            procs[rank] = proc
            proc.stdin.write(token + "\n")
            proc.stdin.flush()
        for proc in procs.values():
            if proc.stdout.readline().strip() != "ready":
                raise RuntimeError("NCCL init failed")

        def validate():
            seen = {dev: int(pid) for dev, pid in (row.split(", ") for row in smi("compute-apps=gpu_uuid,pid"))}
            if any(p.poll() is not None or seen.get(gpus[r % width]) != p.pid for r, p in procs.items()):
                raise ValueError("GPU process mapping mismatch")
            return [
                {
                    "rank": r,
                    "uuid": gpus[r % width],
                    "pid": p.pid,
                    "start_ticks": Path(f"/proc/{p.pid}/stat").read_text().rsplit(")", 1)[-1].split()[19],
                }
                for r, p in procs.items()
            ]

        before = validate()
        Path("owners.json").write_text(json.dumps(before))
        send(initialized=len(before))
        start = int(input())
        for proc in procs.values():
            proc.stdin.write(str(start) + "\n")
            proc.stdin.flush()
        deadline = time.monotonic() + 18
        for proc in procs.values():
            if not select.select([proc.stdout], [], [], max(0, deadline - time.monotonic()))[0]:
                raise TimeoutError("rank timeout after synchronized start")
            if proc.stdout.readline().strip() != "complete":
                raise RuntimeError("validation failed")
        if validate() != before:
            raise RuntimeError("ownership changed")
        Path("owners-end.json").write_text(json.dumps(before))
        for proc in procs.values():
            proc.stdin.write("close\n")
            proc.stdin.flush()
        if any(proc.wait(timeout=30) != 0 for proc in procs.values()):
            raise RuntimeError("worker failed")
        send(verified=len(before))
    finally:
        Path("exit-observed.json").write_text(json.dumps({r: p.poll() for r, p in procs.items()}))
        for p in procs.values():
            if p.poll() is None:
                p.terminate()
        for p in procs.values():
            try:
                p.wait(timeout=4)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait(timeout=3)


def rank():
    r, n = map(int, sys.argv[2:4])
    token = bytes.fromhex(input().strip())
    from contextlib import nullcontext

    trace = os.environ.get("CAPTURE") == "1"
    if trace:
        from observe import record
    with record(r, n) if trace else nullcontext():
        cuda = C.CDLL("libcudart.so.12", mode=C.RTLD_GLOBAL)
        nccl = C.CDLL("libnccl.so.2")
        p = C.c_void_p
        comm, stream, src, dst = p(), p(), p(), p()
        call(cuda.cudaSetDevice, 0)
        call(cuda.cudaStreamCreate, C.byref(stream))
        count = 32768
        call(cuda.cudaMalloc, C.byref(src), count * 4 * n)
        call(cuda.cudaMalloc, C.byref(dst), count * 4 * n)
        call(nccl.ncclCommInitRank, C.byref(comm), n, UID.from_buffer_copy(token), r)
        if info(nccl, "ncclCommCount", comm) != n or info(nccl, "ncclCommUserRank", comm) != r:
            raise RuntimeError("unexpected communicator")
        ident = dict(
            rank=r,
            nranks=n,
            comm_digest=hashlib.sha256(token).hexdigest(),
            host=socket.gethostname(),
            boot=Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
            pid=os.getpid(),
            gpu=os.environ["CUDA_VISIBLE_DEVICES"],
            nccl=info(nccl, "ncclGetVersion"),
            cuda=info(cuda, "cudaRuntimeGetVersion"),
        )
        print("ready", flush=True)
        start = int(input())
        with open("operations.jsonl", "x", buffering=1) as out:
            for seq, late in enumerate([[], [], [0], [n - 1], [1, n - 2], []]):
                for j, op in enumerate(("AllReduce", "AllGather", "ReduceScatter")):
                    base = seq * 30 + j * 5
                    chunk = lambda v: struct.pack("<f", float(v)) * count
                    v = base + r + 1
                    full = n * base + n * (n + 1) // 2
                    payload = chunk(v) if j != 2 else b"".join(chunk(v + k) for k in range(n))
                    expected = (
                        chunk(full)
                        if j == 0
                        else b"".join(chunk(base + k + 1) for k in range(n))
                        if j == 1
                        else chunk(full + n * r)
                    )
                    call(cuda.cudaMemcpy, src, payload, len(payload), 1)
                    call(cuda.cudaMemset, dst, 255, len(expected))
                    call(cuda.cudaDeviceSynchronize)
                    deadline = start + seq * 900000000 + j * 285000000
                    if deadline < time.time_ns():
                        raise RuntimeError("missed common window")
                    delay = 120000000 if r in late else 0
                    time.sleep(max(0, deadline + delay - time.time_ns()) / 1e9)
                    t = time.time_ns()
                    before = time.monotonic_ns()
                    args = [src, dst, C.c_size_t(count), 7] + ([] if j == 1 else [0]) + [comm, stream]
                    if os.environ.get("INJECT_EXIT") == "1" and r == n - 1 and seq == 2 and j == 0:
                        Path("fault.json").write_text(
                            json.dumps(
                                dict(rank=r, seq=seq, at_ns=time.time_ns(), reason="rank exit before AllReduce")
                            )
                        )
                        os._exit(42)
                    call(getattr(nccl, "nccl" + op), *args)
                    submitted = time.monotonic_ns()
                    call(cuda.cudaStreamSynchronize, stream)
                    end = time.monotonic_ns()
                    got = C.create_string_buffer(len(expected))
                    call(cuda.cudaMemcpy, got, dst, len(expected), 2)
                    row = dict(
                        **ident,
                        seq=seq,
                        op=op,
                        warmup=seq == 0,
                        start_ns=deadline,
                        arrival_ns=t,
                        injected_ns=delay,
                        host_api_ns=submitted - before,
                        host_sync_ns=end - submitted,
                        host_elapsed_ns=end - before,
                        output_bytes=len(expected),
                        verified=got.raw == expected,
                        output_sha256=hashlib.sha256(got.raw).hexdigest(),
                        expected_sha256=hashlib.sha256(expected).hexdigest(),
                    )
                    out.write(json.dumps(row) + "\n")
                    if not row["verified"]:
                        raise ValueError("wrong reduction")
            os.fsync(out.fileno())
        print("complete", flush=True)
        if input() != "close":
            raise RuntimeError("unexpected close")
        call(nccl.ncclCommDestroy, comm)
        call(cuda.cudaStreamDestroy, stream)
        call(cuda.cudaFree, src)
        call(cuda.cudaFree, dst)


if __name__ == "__main__":
    if sys.argv[1] == "rank":
        rank()
    else:
        host()
