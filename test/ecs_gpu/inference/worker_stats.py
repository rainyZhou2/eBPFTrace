# SPDX-License-Identifier: Apache-2.0
"""Read-only Linux sidecar for one inference runner and its observed descendants."""

import argparse
from collections import Counter
from contextlib import contextmanager
import json
import os
from pathlib import Path
import time


MAX_PROCESSES = 64
MAX_THREADS = 1024
MAX_DEPTH = 16
MAX_FILE = 65536
MAX_LOG = 128 << 20


@contextmanager
def directory(path, parent=None):
    # Open proc directories pin the task identity. A recycled numeric PID must
    # not redirect reads from an already attached runner to another process.
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent)
    try:
        yield fd
    finally:
        os.close(fd)


def read(fd, name):
    with os.fdopen(os.open(name, os.O_RDONLY | os.O_NOFOLLOW, dir_fd=fd), "rb") as stream:
        data = stream.read(MAX_FILE + 1)
    if len(data) > MAX_FILE:
        raise ValueError("oversized proc field")
    return data


def identity(fd, expected):
    prefix, _, fields = read(fd, "stat").rpartition(b") ")
    pid, _, name = prefix.partition(b" (")
    fields = fields.split()
    if pid != str(expected).encode() or len(fields) < 20:
        raise ValueError("inconsistent proc stat")
    if fields[0] in (b"Z", b"X", b"x"):
        raise ProcessLookupError("exited")
    return int(fields[1]), int(fields[19]), name[:64].decode("utf-8", "replace")


def counters(fd, pid, issues):
    fields = dict(line.split(b":", 1) for line in read(fd, "status").splitlines() if b":" in line)
    if int(fields.get(b"Tgid", -1)) != pid:
        raise ValueError("foreign task")
    result = dict(
        voluntary=int(fields.get(b"voluntary_ctxt_switches", -1)),
        involuntary=int(fields.get(b"nonvoluntary_ctxt_switches", -1)),
    )
    try:
        runtime, delay, slices = map(int, read(fd, "schedstat").split())
    except FileNotFoundError:
        runtime = delay = slices = 0
    if runtime or delay or slices:
        result.update(runtime_ns=runtime, runqueue_ns=delay, slices=slices)
    else:
        # Linux may expose an all-zero schedstat when scheduling accounting is off.
        issues["schedstat_unavailable"] += 1
    if min(result.values()) < 0:
        raise ValueError("missing or negative task counters")
    return result


def snapshot(proc, root, pid, start):
    """Traverse each task's children file only. Recheck ancestry after each subtree."""
    issues = Counter()
    visited = {pid}
    attempts = 0

    def visit(fd, current, parent, depth):
        nonlocal attempts
        ppid, ticks, _ = identity(fd, current)
        if (parent is not None and ppid != parent) or (parent is None and ticks != start):
            raise ProcessLookupError("changed ancestry or PID generation")
        rows, children = {}, set()
        with directory("task", fd) as tasks, os.scandir(tasks) as items:
            for item in items:
                if attempts >= MAX_THREADS:
                    issues["thread_limit"] += 1
                    break
                attempts += 1
                tid = int(item.name)
                try:
                    with directory(item.name, tasks) as task:
                        _, generation, name = identity(task, tid)
                        counts = counters(task, current, issues)
                        at_ns = time.time_ns()
                        key = current, ticks, tid, generation, os.fstat(task).st_ino
                        rows[key] = dict(ppid=ppid, name=name, at_ns=at_ns, counters=counts)
                        try:
                            child_ids = read(task, "children")
                        except FileNotFoundError:
                            issues["children_unavailable"] += 1
                            continue
                        for token in child_ids.split():
                            child = int(token)
                            if child <= 1 or child in visited or child == os.getpid():
                                continue
                            if len(visited) >= MAX_PROCESSES or depth >= MAX_DEPTH:
                                issues["tree_limit"] += 1
                                break
                            visited.add(child)
                            children.add(child)
                except (FileNotFoundError, ProcessLookupError):
                    issues["task_lost"] += 1
                except (OSError, ValueError):
                    issues["task_read_error"] += 1
        for child in sorted(children):
            try:
                with directory(proc / str(child)) as worker:
                    rows.update(visit(worker, child, current, depth + 1))
            except (FileNotFoundError, ProcessLookupError):
                issues["process_lost"] += 1
            except (OSError, ValueError):
                issues["process_read_error"] += 1
        new_parent, new_ticks, _ = identity(fd, current)
        if new_ticks != ticks or (parent is not None and new_parent != parent):
            raise ProcessLookupError("subtree detached during collection")
        return rows

    return visit(root, pid, None, 0), issues


def changes(previous, current, issues):
    rows = []
    for key, row in current.items():
        old = previous.get(key)
        values = row["counters"]
        record = None
        if old is not None:
            before = old["counters"]
            if (
                values.keys() != before.keys()
                or any(values[k] < before[k] for k in values)
                or row["at_ns"] <= old["at_ns"]
            ):
                issues["baseline_reset"] += 1
            elif values == before and row["name"] == old["name"] and row["ppid"] == old["ppid"]:
                continue
            else:
                record = dict(
                    identity=key,
                    **row,
                    from_ns=old["at_ns"],
                    delta={k: v - before[k] for k, v in values.items()},
                )
        rows.append(record or dict(identity=key, **row))
    return rows


def observe(proc, pid, start_ticks, out, duration, interval_ms):
    started = time.monotonic_ns()
    deadline = started + duration * 1_000_000_000
    cpu_start = time.process_time_ns()
    previous, totals = {}, Counter()
    samples, observed, reason = 0, 0, "duration"
    with directory(proc / str(pid)) as root:
        _, start, _ = identity(root, pid)
        if start_ticks is not None and start_ticks != start:
            raise ValueError("runner PID was reused before attachment")
        with out.open("xb") as stream:

            def write(record):
                data = json.dumps(record, separators=(",", ":")).encode() + b"\n"
                if stream.tell() + len(data) > MAX_LOG - 4096 and record["kind"] == "sample":
                    return False
                stream.write(data)
                stream.flush()
                return True

            write(
                dict(
                    kind="start",
                    pid=pid,
                    start_ticks=start,
                    ticks_per_s=os.sysconf("SC_CLK_TCK"),
                    identity_fields=[
                        "pid",
                        "pid_start_ticks",
                        "tid",
                        "tid_start_ticks",
                        "task_inode",
                    ],
                    time_ns=time.time_ns(),
                    interval_ms=interval_ms,
                    duration_s=duration,
                    scope="sampled_process_tree",
                    unchanged_threads_omitted=True,
                )
            )
            while time.monotonic_ns() < deadline:
                begin = time.monotonic_ns()
                wall = time.time_ns()
                try:
                    current, issues = snapshot(proc, root, pid, start)
                except (FileNotFoundError, ProcessLookupError):
                    reason = "runner_gone"
                    break
                rows = changes(previous, current, issues)
                detached = sorted(previous.keys() - current.keys())
                end = time.monotonic_ns()
                if not write(
                    dict(
                        kind="sample",
                        sequence=samples,
                        begin_ns=wall,
                        end_ns=time.time_ns(),
                        monotonic_ns=begin,
                        scan_ns=end - begin,
                        issues=issues,
                        observed_threads=len(current),
                        changed=rows,
                        detached=detached,
                    )
                ):
                    reason = "log_limit"
                    break
                samples += 1
                observed += sum("runtime_ns" in row["counters"] for row in current.values())
                totals.update(issues)
                previous = current
                now = time.monotonic_ns()
                # Leave at least one scan's worth of idle time after an overrun.
                wake = min(deadline, begin + max(interval_ms * 1_000_000, 2 * (now - begin)))
                if wake > now:
                    time.sleep((wake - now) / 1e9)
            write(
                dict(
                    kind="stop",
                    reason=reason,
                    samples=samples,
                    schedstat_thread_samples=observed,
                    issues=totals,
                    time_ns=time.time_ns(),
                    observer_cpu_ns=time.process_time_ns() - cpu_start,
                    duration_ns=time.monotonic_ns() - started,
                )
            )
    if not observed or reason == "log_limit":
        raise RuntimeError(f"incomplete worker observation: {reason}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pid", type=int, required=True)
    parser.add_argument("--start-ticks", type=int, help="expected /proc/PID/stat field 22")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--duration", type=int, default=900)
    parser.add_argument("--interval-ms", type=int, default=200)
    args = parser.parse_args()
    if not 1 < args.pid <= 4194304 or args.pid == os.getpid():
        parser.error("select the runner PID")
    if not 1 <= args.duration <= 3600 or not 50 <= args.interval_ms <= 5000:
        parser.error("duration must be 1..3600 seconds and interval 50..5000 ms")
    os.umask(0o077)
    observe(Path("/proc"), args.pid, args.start_ticks, args.out, args.duration, args.interval_ms)


if __name__ == "__main__":
    main()
