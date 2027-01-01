"""Control for page placement on two NUMA nodes, scoped to anonymous test mappings."""

from contextlib import contextmanager
import ctypes as c
import json
import mmap
import os
from pathlib import Path
import random
import statistics
import time


SIZE = 32 << 20
MPOL_BIND = 2


def address(mapping):
    return c.addressof(c.c_char.from_buffer(mapping))


def placement(mapping, node):
    # Adjacent anonymous regions may merge in numa_maps. Query each resident page, never move it.
    numa = c.CDLL("libnuma.so.1", use_errno=True)
    count = SIZE // mmap.PAGESIZE
    base = address(mapping)
    pages = (c.c_void_p * count)(*(base + k * mmap.PAGESIZE for k in range(count)))
    status = (c.c_int * count)(*([-1] * count))
    if numa.move_pages(0, c.c_ulong(count), pages, None, status, 0):
        error = c.get_errno()
        raise OSError(error, os.strerror(error))
    if any(n != node for n in status):
        raise RuntimeError("actual page placement could not be confirmed")
    return dict(node=node, pages=count)


@contextmanager
def region(node, value):
    numa = c.CDLL("libnuma.so.1", use_errno=True)
    mask = c.c_ulong(1 << node)
    with mmap.mmap(-1, SIZE, flags=mmap.MAP_ANONYMOUS | mmap.MAP_PRIVATE) as memory:
        memory.madvise(mmap.MADV_NOHUGEPAGE)
        if numa.mbind(
            c.c_void_p(address(memory)),
            c.c_ulong(SIZE),
            MPOL_BIND,
            c.byref(mask),
            c.c_ulong(c.sizeof(mask) * 8),
            0,
        ):
            error = c.get_errno()
            raise OSError(error, os.strerror(error))
        c.memset(address(memory), value, SIZE)
        yield memory


def run():
    affinity = os.sched_getaffinity(0)
    if len(affinity) != 1:
        raise ValueError("pin to one authorized core")
    cpu = min(affinity)
    nodes = list(Path(f"/sys/devices/system/cpu/cpu{cpu}").glob("node[0-9]*"))
    if len(nodes) != 1 or nodes[0].name not in ("node0", "node1"):
        raise ValueError("expected a CPU on NUMA node zero or one")
    local = int(nodes[0].name[-1])
    order = [[local, 1 - local], [1 - local, local]] * 5
    random.Random(184).shuffle(order)
    samples = []
    with region(local, 0) as dest:
        for pair, sequence in enumerate(order):
            for node in sequence:
                with region(node, node + 1) as source:
                    src, dst = address(source), address(dest)
                    before = placement(source, node)
                    placement(dest, local)
                    c.memmove(dst, src, SIZE)
                    start = time.monotonic_ns()
                    for _ in range(8):
                        c.memmove(dst, src, SIZE)
                    duration = time.monotonic_ns() - start
                    if c.CDLL(None).memcmp(c.c_void_p(src), c.c_void_p(dst), c.c_ulong(SIZE)):
                        raise RuntimeError("copy verification failed")
                    placement(dest, local)
                    samples.append(
                        dict(
                            pair=pair,
                            cpu=cpu,
                            read_node=node,
                            write_node=local,
                            bytes=8 * SIZE,
                            elapsed_ns=duration,
                            gb_s=8 * SIZE / duration,
                            before=before,
                            after=placement(source, node),
                        )
                    )
    print(
        json.dumps(
            dict(
                samples=samples,
                median_gb_s={
                    label: statistics.median(s["gb_s"] for s in samples if s["read_node"] == node)
                    for label, node in (("same", local), ("other", 1 - local))
                },
            )
        )
    )


if __name__ == "__main__":
    run()
