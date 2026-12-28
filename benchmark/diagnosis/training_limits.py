# SPDX-License-Identifier: Apache-2.0
"""Apply quota or reclaim to one disposable rank cgroup, never to a shared or existing cgroup."""

from contextlib import contextmanager
import os
from pathlib import Path
import tempfile
import time

from allocation import require


@contextmanager
def child(params, trial):
    delegated = Path(params["delegated_cgroup"])
    root = Path("/sys/fs/cgroup")
    require(os.geteuid() != 0 and delegated.is_absolute() and delegated.resolve(strict=True) == delegated
            and delegated.parent.is_relative_to(root) and delegated.name.startswith("etrace-test-")
            and delegated.stat().st_uid == os.geteuid() and (root / "cgroup.controllers").is_file()
            and not (delegated / "cgroup.procs").read_text().strip())
    feature = "cpu" if trial["case"] == "cpu_quota" else "memory"
    require(feature in (delegated / "cgroup.subtree_control").read_text().split())
    path = delegated / ("trial-" + trial["attempt"])
    path.mkdir(mode=0o700)
    try:
        require((path / ("cpu.max" if feature == "cpu" else "memory.reclaim")).exists())
        yield path
    finally:
        path.rmdir()


def _counter(path, case):
    name, key = ("cpu.stat", "nr_throttled") if case == "cpu_quota" else ("memory.stat", "pgsteal")
    values = dict(line.split() for line in (path / name).read_text().splitlines())
    return int(values[key])


def attach(path):
    require(not (path / "cgroup.procs").read_text().strip())
    (path / "cgroup.procs").write_text(str(os.getpid()))
    require((path / "cgroup.procs").read_text().split() == [str(os.getpid())])


def measure(path, trial):
    case = trial["case"]
    require((path / "cgroup.procs").read_text().split() == [str(os.getpid())])
    before = _counter(path, case)
    begin = time.monotonic_ns()
    duration = trial["delay_ms"] * 1_000_000
    if case == "cpu_quota":
        quota = path / "cpu.max"
        original = quota.read_text()
        try:
            quota.write_text("2000 20000")
            # A small compute-bound batch in the selected rank must span at least one throttling period.
            for _ in range(20000):
                sum(i * i for i in range(2000))
                if time.monotonic_ns() - begin >= max(duration, 50_000_000):
                    break
        finally:
            quota.write_text(original)
        require(quota.read_text() == original)
    else:
        with tempfile.TemporaryFile(dir=Path.cwd()) as cache:
            cache.write(bytes(8 << 20))
            cache.flush()
            os.fsync(cache.fileno())
            for _ in range(64):
                (path / "memory.reclaim").write_text(str(1 << 20))
                if time.monotonic_ns() - begin >= duration:
                    break
                cache.seek(0)
                require(len(cache.read()) == 8 << 20)
    end = time.monotonic_ns()
    after = _counter(path, case)
    require(after > before and end - begin >= duration)
    return dict(stage=case, begin_ns=begin, end_ns=end), dict(before=before, after=after)
