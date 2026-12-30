# Off-CPU overhead

This benchmark measures the cost of the off-CPU source on a real Linux kernel. The workload is a multi-threaded pthread mutex/futex loop; it is not a mock of the eBPF path. The same workload runs with and without the agent, and throughput plus the agent cgroup CPU are recorded.

## Results

Measured on 2026-11-26:

| Item | Value |
|---|---|
| Host | Docker Desktop Linux VM |
| Kernel | `7.0.14-linuxkit`, aarch64 |
| CPUs | 10 vCPU |
| Memory | 8 GiB |
| Workload | 8 threads, 10 s, pthread mutex/futex loop |
| Agent source | off-CPU, `min_block=1us`, `chain_depth=0`, `slow_event=0`, user stacks |
| Policy | disabled |
| Collector | in-memory, no ClickHouse |

### Full fidelity: `sample_percent=100`

`kernel.bpf_stats_enabled` was off for these runs.

| Run | Baseline ops | eTrace ops | Agent CPU |
|---|---:|---:|---:|
| 1 | 343,953,465 | 288,550,861 | 43 ms |
| 2 | 331,787,607 | 290,227,321 | 44 ms |
| 3 | 332,253,236 | 287,331,431 | 52 ms |

Mean baseline: **335,998,103 ops / 10 s** (33.60 M ops/s).
Mean eTrace: **288,703,204 ops / 10 s** (28.87 M ops/s).
Mean throughput regression: **14.1%**.
Agent cgroup CPU: **0.43–0.52% of one core**.

### Always-on: `sample_percent=10`

The same workload with 10% stack sampling. Untraced waits outside the sample skip both kernel and user stack capture and event emission; aggregate time and counts remain complete, but stack attribution is sampled. Traced events are always kept.

| Run | Baseline ops | eTrace ops | Agent CPU |
|---|---:|---:|---:|
| 1 | 327,900,147 | 330,937,936 | 42 ms |
| 2 | 328,100,226 | 321,147,654 | 40 ms |
| 3 | 332,804,394 | 313,636,544 | 41 ms |

Mean baseline: **329,601,589 ops / 10 s**.
Mean eTrace: **321,907,378 ops / 10 s**.
Mean throughput regression: **2.3%**.
Agent cgroup CPU: **0.40–0.42% of one core**.

The agent CPU number excludes BPF program CPU: BPF runs in the context of the traced task, not in the agent process. The throughput delta is therefore the relevant overhead measurement; `kernel.bpf_stats_enabled` can expose the kernel-side run time separately.

## Run

```sh
make build
RUNS=3 THREADS=8 DURATION=10 benchmark/overhead/run.sh
```

`benchmark/overhead/agent.yaml` uses `sample_percent: 10`. Set it to 100 to reproduce the full-fidelity result. The script builds `workload.c` in the builder image, starts an in-memory collector, and runs baseline and traced cases in the same Docker network. It requires a privileged Docker host with BPF support.

## Scope

This is a blocking-heavy microbenchmark, not a database or training benchmark. It isolates the cost of wait capture and stack collection. Results on a different kernel, CPU, or workload will differ; publish the host and workload with any comparison. The always-on result trades stack attribution for throughput: aggregate counts are complete, but only sampled waits have stacks. Use `sample_percent=100` when full stack detail matters.
## Run

```sh
make build
RUNS=3 THREADS=8 DURATION=10 benchmark/overhead/run.sh
```

The script builds `workload.c` in the builder image, starts an in-memory collector, and runs baseline and traced cases in the same Docker network. It requires a privileged Docker host with BPF support.

## Scope

This is a blocking-heavy microbenchmark, not a database or training benchmark. It isolates the cost of wait capture and stack collection. Results on a different kernel, CPU, or workload will differ; publish the host and workload with any comparison.

## Local recorder pairs

Run on an isolated Linux host with the repository's eBPF prerequisites, Python 3,
GCC and a private writable `/tmp`. Supply a new output directory on an executable
filesystem. Each trial starts a new lockchain process. The traced arm also starts
a new local agent and waits for its control socket before releasing the workload.

```sh
python3 -B -m unittest discover -s benchmark/overhead -p test_local.py
python3 -B benchmark/overhead/local.py --binary /build/etrace --pairs 2 --seconds 5 \
  --revision "$(git rev-parse HEAD)" --out /tmp/local-overhead
```

The two-pair run checks instrumentation. Use `--pairs 30 --seconds 60` for a
longer measurement. Both arms time the same lockchain rounds at their stdout
flush boundary. Each has two seconds of warmup and one-second resource samples.
The ordering balances which arm starts first and shuffles blocks using `--seed`.
Each trial keeps timestamps, TIDs and logs. Traced trials also keep the exact
input YAML, capabilities and status responses. Temporary agent state is removed
after shutdown.

`report.json` includes paired signed changes, nearest-rank latency percentiles,
per-process Linux CPU, RSS and write counters, map estimates, policy, pressure,
recorder bytes and reported gaps. Process CPU uses clock ticks divided by elapsed
wall time. BPF CPU is a separate sampled estimate. Missing BPF timing keeps the
result insufficient. The map estimate and process write counters do not measure
all kernel memory, filesystem amplification or node traffic.

At 30 complete pairs the harness compares the one-sided 95% upper limits of
5,000 bootstrap resamples of paired mean changes against 1% throughput loss and
3% P99 growth. Resource checks apply to every measured trial. Exit 1 indicates a
guardrail failure and 2 an incomplete trial. Exit 0 includes short or incomplete
coverage marked `INSUFFICIENT`. Inspect the outcome before using the results.
This workload measures lock contention. Training steps, inference, SDK, devices
and fleet behavior need independent experiments.
