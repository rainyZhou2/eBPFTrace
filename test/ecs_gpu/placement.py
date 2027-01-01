# SPDX-License-Identifier: Apache-2.0
"""Optional Linux rank placement for paired measurements on dedicated hosts."""

from contextlib import contextmanager
from dataclasses import dataclass
import json
import os


@dataclass(frozen=True)
class Placement:
    workers: tuple
    capture: tuple
    main: int


def layout(raw, allowed):
    if len(raw) > 4096:
        raise ValueError("CPU plan exceeds budget")
    rows = json.loads(raw)
    if type(rows) is not list or len(rows) != 8:
        raise ValueError("expected eight CPU assignments")
    used = set()
    result = []
    for row in rows:
        if type(row) is not list or not 4 <= len(row) <= 32:
            raise ValueError(
                "expected worker CPUs, two capture CPUs and one training CPU"
            )
        for cpu in row:
            if type(cpu) is not int or cpu not in allowed or cpu in used:
                raise ValueError("overlapping or unavailable CPU")
            used.add(cpu)
        result.append(Placement(tuple(row[:-3]), tuple(row[-3:-1]), row[-1]))
    return result


@contextmanager
def assigned(cpus):
    if cpus is None:
        yield
        return
    original = os.sched_getaffinity(0)
    try:
        os.sched_setaffinity(0, cpus)
        if os.sched_getaffinity(0) != set(cpus):
            raise RuntimeError("partial CPU assignment")
        yield
    finally:
        os.sched_setaffinity(0, original)
