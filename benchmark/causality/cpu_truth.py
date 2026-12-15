"""Controlled Linux workloads. Write ground truth separately from application observations.

Run only on a disposable CPU test machine. --cgroup-root must be a delegated v2
subtree with CPU and memory controllers already enabled for children.
"""
import argparse
import contextlib
import hashlib
import json
import multiprocessing
import os
from pathlib import Path
import socket
import statistics
import subprocess
import tempfile
import threading
import time
import uuid


def receive(pipe):
    if not pipe.poll(10):
        raise TimeoutError("workload handshake timed out")
    return pipe.recv()


def execute(pipe, family, active, token, cpu_ns):
    if receive(pipe) != "start":
        raise RuntimeError("missing start")
    with contextlib.ExitStack() as stack:
        if family == "mutex":
            mutex = threading.Lock()
            if active:
                mutex.acquire()

                def release():
                    if receive(pipe) != "release":
                        raise RuntimeError("missing unlock")
                    mutex.release()

                owner = threading.Thread(target=release)
                owner.start()
                stack.callback(owner.join, 5)
        elif family == "tcp":
            listener = stack.enter_context(socket.socket())
            listener.settimeout(5)
            listener.bind(("127.0.0.1", 0))
            listener.listen(1)
            pipe.send(listener.getsockname())
            stream = stack.enter_context(listener.accept()[0])
            stream.settimeout(5)
        elif family in ("io", "reclaim"):
            output = stack.enter_context(tempfile.TemporaryFile())
            block = bytes(1024 * 1024)
        pipe.send("ready")
        begin = time.monotonic_ns()
        if family == "mutex":
            if not mutex.acquire(timeout=5):
                raise TimeoutError("mutex")
            mutex.release()
        elif family == "tcp":
            if stream.recv(1) != b"x":
                raise RuntimeError("TCP sender closed")
        elif family == "io":
            output.write(block)
            if active:
                os.fdatasync(output.fileno())
        elif family == "reclaim":
            for _ in range(32):
                output.write(block)
            os.fdatasync(output.fileno())
        else:
            target = time.process_time_ns() + cpu_ns
            digest = bytes(8192)
            while time.process_time_ns() < target:
                digest = hashlib.sha256(digest).digest()
        pipe.send(dict(task=os.getpid(), generation=token, start_ns=begin, end_ns=time.monotonic_ns(),
                       operation=family, active=active))


def counters(path):
    return {key: int(value) for key, value in
            (line.split() for line in path.read_text(encoding="ascii").splitlines())}


@contextlib.contextmanager
def process(stack, family, active, generation, cpu_ns, root, quota):
    group = None
    if family in ("quota", "reclaim"):
        group = root / ("etrace-" + generation)
        group.mkdir()
        stack.callback(group.rmdir)
        if family == "quota":
            (group / "cpu.max").write_text(f"{quota if active else 'max'} 10000", encoding="ascii")
        elif active:
            (group / "memory.high").write_text(str(12 * 1024 * 1024), encoding="ascii")
    ctx = multiprocessing.get_context("fork")
    controller, worker = ctx.Pipe()
    stack.enter_context(controller)
    task = ctx.Process(target=execute, args=(worker, family, active, generation, cpu_ns))
    task.start()
    worker.close()
    try:
        if group:
            (group / "cgroup.procs").write_text(str(task.pid), encoding="ascii")
        controller.send("start")
        if family == "tcp":
            stream = stack.enter_context(socket.create_connection(receive(controller), timeout=5))
        if receive(controller) != "ready":
            raise RuntimeError("workload not ready")
        result = {}
        yield result
        if active and family in ("mutex", "tcp"):
            time.sleep(.04)
        if family == "tcp":
            stream.sendall(b"x")
        if active and family == "mutex":
            controller.send("release")
        observation = receive(controller)
        if family == "quota":
            observation["nr_throttled"] = counters(group / "cpu.stat")["nr_throttled"]
        elif family == "reclaim":
            observation["pgscan"] = counters(group / "memory.stat")["pgscan"]
        task.join(5)
        if task.exitcode != 0:
            raise RuntimeError(f"child failed: {task.exitcode}")
        result.update(observation)
    finally:
        if task.is_alive():
            task.kill()
            task.join(5)
        task.close()


def sample(family, case, root, quota=2500, cpu_ns=50_000_000):
    generation = uuid.uuid4().hex
    request = uuid.uuid4().hex
    with contextlib.ExitStack() as stack:
        start = time.monotonic_ns()
        with process(stack, family, case != "control", generation, cpu_ns, root, quota) as injected:
            if case == "adjacent":
                with process(stack, family, False, uuid.uuid4().hex, cpu_ns, root, quota) as target:
                    pass
            else:
                target = injected
        if case != "control" and family == "quota" and not injected["nr_throttled"]:
            raise RuntimeError("no verified throttling")
        if case != "control" and family == "reclaim" and not injected["pgscan"]:
            raise RuntimeError("no verified reclaim")
        label = dict(family=family, case=case, generation=generation, controller=os.getpid(),
                     injector=injected["task"], start_ns=start, end_ns=time.monotonic_ns(),
                     request=request, task=target["task"],
                     direction="injector->request" if case == "positive" else "none",
                     measurement="application")
        observation = {key: target[key] for key in ("task", "generation", "start_ns", "end_ns")}
        return label, dict(request=request, target=observation, operation=injected)


def intervention(root, binary):
    def measure(quota):
        durations = []
        for _ in range(9):
            _, data = sample("quota", "positive", root, quota)
            run = data["target"]
            durations.append(run["end_ns"] - run["start_ns"])
        return statistics.median(durations)

    model, baseline, training = measure(2500), measure(2500), measure(3333)
    # 50 ms of CPU demand at 1/4, 1/3 and 1/2 of a core.
    result = subprocess.run([str(binary), "--quota", str(model), str(baseline), str(training),
                             "50000000", "100000000"], check=True, timeout=10,
                            capture_output=True, text=True)
    prediction = int(result.stdout)
    holdout = measure(5000)
    actual = baseline - holdout
    error = abs(prediction - actual)
    noise = abs(baseline - model)
    relative = error / actual if actual > noise else None
    print(json.dumps(dict(family="quota", samples=9, baseline_ns=baseline, training_ns=training,
                          held_out_ns=holdout, predicted_saving_ns=prediction, measured_saving_ns=actual,
                          absolute_error_ns=error, noise_ns=noise, relative_error=relative)))
    if relative is None or relative > .10:
        raise RuntimeError("quota benefit inconclusive or outside 10% tolerance")


def compare(directory):
    with (directory / "observations.jsonl").open(encoding="ascii") as stream:
        observations = {row["request"]: row for row in map(json.loads, stream)}
    counts = {}
    with (directory / "labels.jsonl").open(encoding="ascii") as stream:
        for label in map(json.loads, stream):
            data = observations.pop(label["request"])
            target = data["target"]
            operation = data.get("operation")
            if target["task"] != label["task"] or not (
                    label["start_ns"] <= target["start_ns"] < target["end_ns"] <= label["end_ns"]):
                raise RuntimeError("request outside control interval")
            if operation is None and data.get("gap"):
                direction = "unknown"
            elif (operation["task"] != label["injector"] or operation["generation"] != label["generation"]
                  or operation["operation"] != label["family"]):
                raise RuntimeError("incorrect operation identity")
            elif operation["active"] and target["generation"] == operation["generation"]:
                direction = "injector->request"
            else:
                direction = "none"
            if direction != label["direction"]:
                raise RuntimeError(f"control mismatch for {label['request']}")
            counts.setdefault(label["family"], []).append(label["case"])
    if observations or any(sorted(items) != ["adjacent", "control", "gap", "positive"] for items in counts.values()):
        raise RuntimeError("invalid workload matrix")
    print(json.dumps(dict(application_checks=counts, solver_scored=False)))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--cgroup-root", type=Path)
    parser.add_argument("--known-delay", type=Path)
    args = parser.parse_args()
    enabled = set()
    if args.cgroup_root:
        enabled = set((args.cgroup_root / "cgroup.subtree_control").read_text(encoding="ascii").split())
    if args.known_delay and "cpu" not in enabled:
        parser.error("--known-delay requires --cgroup-root with CPU delegated")
    args.output.mkdir(mode=0o700)
    with (args.output / "labels.jsonl").open("x", encoding="ascii") as labels, \
            (args.output / "observations.jsonl").open("x", encoding="ascii") as observations:
        for family in ("mutex", "tcp", "io", "quota", "reclaim"):
            controller = {"quota": "cpu", "reclaim": "memory"}.get(family)
            if controller and controller not in enabled:
                print(json.dumps(dict(family=family, status="unmeasured", reason="controller not delegated")))
                continue
            for case in ("control", "adjacent", "positive"):
                label, data = sample(family, case, args.cgroup_root)
                print(json.dumps(label), file=labels)
                print(json.dumps(data), file=observations)
                if case == "positive":
                    request = uuid.uuid4().hex
                    print(json.dumps(dict(label, request=request, case="gap", direction="unknown")), file=labels)
                    print(json.dumps(dict(request=request, target=data["target"], gap=True)), file=observations)
    compare(args.output)
    if args.known_delay:
        intervention(args.cgroup_root, args.known_delay)


if __name__ == "__main__":
    main()
