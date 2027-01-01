"""Measured transient CPU, page and file workloads in one disposable PID."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import json
import mmap
import os
from pathlib import Path
import random
import resource
import subprocess
import sys
import tempfile
import threading
import time

timeline = []


def counters():
    use = resource.getrusage(resource.RUSAGE_SELF)
    stat = Path("/proc/self/schedstat").read_text().split()
    return dict(
        user_s=use.ru_utime,
        system_s=use.ru_stime,
        minflt=use.ru_minflt,
        majflt=use.ru_majflt,
        voluntary=use.ru_nvcsw,
        involuntary=use.ru_nivcsw,
        main_runqueue_ns=int(stat[1]),
        main_runtime_ns=int(stat[0]),
        reads=use.ru_inblock,
        writes=use.ru_oublock,
    )


@contextmanager
def phase(name, **fields):
    before = counters()
    item = dict(
        name=name,
        pid=os.getpid(),
        native_tid=threading.get_native_id(),
        wall_start_ns=time.time_ns(),
        start_ns=time.monotonic_ns(),
        **fields,
    )
    try:
        yield item
    finally:
        item.update(end_ns=time.monotonic_ns(), wall_end_ns=time.time_ns())
        item["duration_ns"] = item["end_ns"] - item["start_ns"]
        item["process_delta"] = {key: value - before[key] for key, value in counters().items()}
        timeline.append(item)


def burn(seconds):
    deadline = time.monotonic() + seconds
    count = 0
    while time.monotonic() < deadline:
        count += sum(range(200))
    return count


def contention():
    affinity = os.sched_getaffinity(0)
    cpu = min(affinity)
    workers = []
    try:
        os.sched_setaffinity(0, {cpu})
        with phase("runqueue_control", cpu=cpu) as data:
            data["work"] = burn(0.35)
        for _ in range(3):
            workers.append(
                subprocess.Popen([sys.executable, "-B", __file__, "--burn"], stdin=subprocess.DEVNULL)
            )
        with phase("runqueue_competition", cpu=cpu, children=[p.pid for p in workers]) as data:
            data["work"] = burn(0.35)
        for p in workers:
            if p.wait(timeout=3):
                raise RuntimeError("competition worker exited unsuccessfully")
        with phase("runqueue_restored", cpu=cpu) as data:
            data["work"] = burn(0.35)
    finally:
        for process in workers:
            if process.poll() is None:
                process.kill()
            process.wait(timeout=5)
        os.sched_setaffinity(0, affinity)


def locked():
    lock = threading.Lock()
    result = []

    def wait():
        started = time.monotonic_ns()
        if not lock.acquire(timeout=2):
            return
        try:
            result.append([threading.get_native_id(), started, time.monotonic_ns()])
        finally:
            lock.release()

    with lock:
        t = threading.Thread(target=wait)
        t.start()
        time.sleep(0.08)
    t.join(timeout=3)
    if t.is_alive() or len(result) != 1:
        raise RuntimeError("failed to observe lock handoff")
    return result[0]


def faults():
    with mmap.mmap(-1, 16 << 20, flags=mmap.MAP_PRIVATE | mmap.MAP_ANONYMOUS) as memory:
        for i in range(0, len(memory), mmap.PAGESIZE):
            memory[i] = 1


def storage(directory):
    with tempfile.TemporaryFile(dir=directory) as stream:
        fd = stream.fileno()
        block = os.urandom(1 << 20)
        slots = 16
        with phase("sequential_buffered_write", depth=1, bytes=slots * len(block)) as data:
            durations = []
            for i in range(slots):
                t = time.monotonic_ns()
                if os.pwrite(fd, block, i * len(block)) != len(block):
                    raise IOError("short write")
                durations.append(time.monotonic_ns() - t)
            data["latencies_ns"] = durations
        with phase("checkpoint_fsync"):
            os.fsync(fd)
        # Eviction is advisory and scoped exclusively to this file.
        os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)
        for name in ("sequential_read_after_fadvise", "sequential_reread"):
            with phase(name, bytes=slots * len(block), depth=1) as data:
                durations = []
                for i in range(slots):
                    t = time.monotonic_ns()
                    result = os.pread(fd, len(block), i * len(block))
                    durations.append(time.monotonic_ns() - t)
                    if result != block:
                        raise IOError("readback mismatch")
                data["latencies_ns"] = durations
        rng = random.Random(673)
        for workers in (1, 4):
            for write in (True, False):
                indexes = rng.sample(range(slots * len(block) // 4096), 128)

                def operation(i):
                    pos = i * 4096
                    offset = pos % len(block)
                    buf = block[offset : offset + 4096]
                    t = time.monotonic_ns()
                    if write:
                        if os.pwrite(fd, buf, pos) != len(buf):
                            raise IOError("short random write")
                        os.fsync(fd)
                    elif os.pread(fd, len(buf), pos) != buf:
                        raise IOError("random read mismatch")
                    return time.monotonic_ns() - t

                if not write:
                    os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)
                with phase(
                    "random_write_fsync" if write else "random_read",
                    worker_limit=workers,
                    block_size=4096,
                    count=len(indexes),
                ) as data:
                    with ThreadPoolExecutor(max_workers=workers) as pool:
                        data["latencies_ns"] = list(pool.map(operation, indexes, timeout=30))


def main():
    folder = Path(sys.argv[1]).resolve(strict=True)
    if sys.stdin.buffer.read(1) != b"x":
        raise RuntimeError("missing release command")
    with phase("baseline"):
        time.sleep(0.25)
    contention()
    with phase("lock_contention", requested_ns=80_000_000, repeats=5) as data:
        data["lock_waits"] = [locked() for _ in range(5)]
    with phase("minor_fault_burst", bytes=16 << 20):
        faults()
    storage(folder)
    with phase("fault_and_lock_overlap") as data:
        with ThreadPoolExecutor(max_workers=2) as pool:
            begin = time.monotonic_ns()
            holder = pool.submit(locked)
            time.sleep(0.01)
            t0 = time.monotonic_ns()
            faults()
            t1 = time.monotonic_ns()
            data.update(begin_ns=begin, lock_wait=holder.result(timeout=4), fault_range=[t0, t1])
    with phase("normal_restored") as data:
        data["work"] = burn(0.35)
    print(json.dumps(timeline), flush=True)
    if sys.stdin.buffer.read(1) != b"q":
        raise RuntimeError("missing completion confirmation")


if __name__ == "__main__":
    if sys.argv[1:] == ["--burn"]:
        burn(0.5)
    else:
        main()
