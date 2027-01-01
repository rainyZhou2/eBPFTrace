"""Measure scoped Agent overhead on a real CUDA target without the CUPTI subscriber."""

from contextlib import ExitStack
import json
import os
from pathlib import Path
import random
import select
import statistics
import subprocess as sp
import sys
import time
from metrics import interval, percentile


def token(pipe, want, timeout):
    if not select.select([pipe], [], [], timeout)[0] or pipe.readline().strip() != want:
        raise RuntimeError(f"expected {want}")


def child():
    from gpu import runtime, workload, call

    os.sched_setaffinity(0, {4})
    call(runtime().cudaSetDevice, 0)
    print("ready", flush=True)
    token(sys.stdin, "go", 35)
    import gpu

    steps = []

    def sample(**row):
        steps.append(
            [row["start_ns"], row["host_elapsed_ns"], row["gpu_ns"]["compute"]]
        )

    gpu.emit = sample
    workload("control", iterations=1280)
    dest = Path(sys.argv[2])
    (dest / "steps.json").write_text(json.dumps(steps))
    print("done", flush=True)
    token(sys.stdin, "close", 35)


def run(where, mode):
    from host_session import session, running, save
    from local import process

    where.mkdir(mode=0o700)
    with ExitStack() as stack:
        err = stack.enter_context((where / "child.log").open("xb"))
        target = stack.enter_context(
            running(
                [sys.executable, "-B", __file__, "child", str(where)],
                err,
                stdin=sp.PIPE,
                stdout=sp.PIPE,
                text=True,
            )
        )
        token(target.stdout, "ready", 25)
        if mode != "off":
            agent, client = stack.enter_context(
                session(Path("host/etrace").resolve(), where, target.pid, mode)
            )
        samples = []
        print("go", file=target.stdin, flush=True)
        for i in range(40):
            if mode != "off":
                state = client.get_status()
                if state["target_pid"] != target.pid:
                    raise ValueError("wrong pid")
                samples.append(
                    dict(t=time.monotonic_ns(), agent=process(agent.pid), status=state)
                )
            if select.select([target.stdout], [], [], 0.25)[0]:
                break
        token(target.stdout, "done", 5)
        print("close", file=target.stdin, flush=True)
        if target.wait(timeout=10):
            raise RuntimeError("workload failed")
        save(where / "monitor.json", samples)
    steps = json.loads((where / "steps.json").read_text())[256:]
    if len(steps) != 1024:
        raise ValueError("incomplete")
    return dict(
        mode=mode,
        sps=1e9 * len(steps) / (steps[-1][0] + steps[-1][1] - steps[0][0]),
        p99=percentile([s[1] for s in steps], 0.99),
        mean=statistics.mean(s[1] for s in steps),
    )


def main():
    sys.path[:0] = ["host/test/ecs_gpu/host", "host/benchmark/overhead"]
    if sp.check_output(
        ["nvidia-smi", "--query-compute-apps=pid", "--format=csv,noheader"], timeout=6
    ).strip():
        raise RuntimeError("busy")
    os.environ["CUDA_VISIBLE_DEVICES"] = "0"
    out = Path(sys.argv[1]).resolve()
    out.mkdir(mode=0o700)
    order = [("standard", "off"), ("off", "standard")] * 8
    random.Random(713).shuffle(order)
    (out / "schedule.json").write_text(json.dumps(order))
    pairs = []
    for i, modes in enumerate(order):
        arms = {m: run(out / f"{i}-{m}", m) for m in modes}
        a, b = arms["off"], arms["standard"]
        pairs.append(
            dict(
                arms=arms,
                loss=100 * (1 - b["sps"] / a["sps"]),
                p99=100 * (b["p99"] / a["p99"] - 1),
                mean=100 * (b["mean"] / a["mean"] - 1),
            )
        )
        print(i, pairs[-1], flush=True)
        (out / "pairs.json").write_text(json.dumps(pairs, indent=2))
    (out / "bounds.json").write_text(
        json.dumps(
            {k: interval([p[k] for p in pairs]) for k in ("loss", "mean", "p99")},
            indent=2,
        )
    )


if __name__ == "__main__":
    if sys.argv[1] == "child":
        child()
    else:
        main()
