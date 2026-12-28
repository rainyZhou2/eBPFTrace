# Causality measurements

Measured on a local Docker Desktop LinuxKit 7.0.14 arm64 VM. These short runs exercise the measurement paths. Host contention and timer granularity limit their use for capacity planning. For deployment, repeat on isolated hardware with representative workloads and a recorded clock error bound.

## P01 CPU capture

Build with `make build`, then run `ETRACE_CPU_BENCH=1 test/e2e/causality/run.sh` only on an isolated Linux test system. The test uses a privileged container and the host PID namespace. [cpu.py](cpu.py) rotates three modes over five rounds. Each round times 300 waits of 4 ms each on one Python thread. Instrumented runs require at least one batch delivered to the collector.

Cells show the median of five runs and the observed range. The p99 column summarizes per-run p99 values. CPU and RSS refer to the agent process.

| Mode | Waits/s | p99 (ms) | CPU cores | RSS (KiB) |
|---|---:|---:|---:|---:|
| Control | 196.059 (191.824–222.402) | 6.082 (5.952–6.153) | — | — |
| Scheduler | 201.919 (200.180–221.103) | 6.112 (6.004–6.204) | 0.0334 (0.0221–0.0400) | 33088 (32916–33208) |
| Scheduler and futex | 201.437 (199.052–229.338) | 6.039 (5.975–6.072) | 0.0265 (0.0218–0.0401) | 33376 (33200–34088) |

At the final scrape in each run, the agent fact counters for rejections, retries, gaps, evictions and overflow were zero. Up to 111584 bytes remained in the spool at a scrape. These samples cannot establish a throughput improvement or a production overhead threshold. Equal-cost adaptive versus static sampling, training step time and inference token latency require separate workload tests.

## C01 known delay

Run `make test-known-delay` five times. [known_delay.cpp](known_delay.cpp) times four independent sleeps using a monotonic clock. One 40 ms sample set defines the service duration. A second 40 ms set and a 30 ms set calibrate the baseline and the effect of a 10 ms reduction. A held-out 15 ms set tests the predicted 25 ms saving. Each run uses the median of 48 samples per condition across two cycles of all 24 orderings.

The initial 11-sample pilot produced three predictions in five runs. Twice the calibration check withheld the estimate. After balancing order and increasing sample count, all five runs passed the unchanged 10% calibration and prediction error limits.

| Run | Measured saving (ms) | Predicted saving (ms) | Absolute relative error |
|---|---:|---:|---:|
| 1 | 24.852 | 25 | 0.60% |
| 2 | 24.802 | 25 | 0.80% |
| 3 | 25.148 | 25 | 0.59% |
| 4 | 24.858 | 25 | 0.57% |
| 5 | 25.944 | 25 | 3.64% |

This experiment covers a single timed service. It supplies no calibration for another diagnosis, resource policy, distributed job or GPU. See the [runbook](../../docs/causality.md) for the independent measurement requirements and the [GPU guide](../../docs/gpu-adapters.md) for hardware acceptance.

## Solver window processing

The [solver benchmark](solver_scale.cpp) ran in one Linux arm64 container with GCC 14.2, C++20 and `-O3 -DNDEBUG`. Each page contains 10,000 events with a single dependency. The timer covers `solve` after warmup. It excludes capture, storage, transport and query latency.

Each of eight rounds ran the baseline, candidate, candidate and baseline in that order. Each invocation ran `etrace_solver_benchmark 10000 100` and `etrace_solver_benchmark 100000 10 10000`. The table pools raw timings per build and workload. P95 and P99 use nearest rank. RSS is the highest process peak across runs.

| Commit | Pages per sample | Samples | Median (µs) | P95 (µs) | P99 (µs) | Peak RSS (KiB) |
|---|---:|---:|---:|---:|---:|---:|
| `364ee3d` | 1 | 1600 | 1858 | 2290 | 3116 | 14032 |
| `216b06c` | 1 | 1600 | 1804 | 2148 | 2605 | 14160 |
| `364ee3d` | 10 | 160 | 18826.5 | 23193 | 34966 | 14032 |
| `216b06c` | 10 | 160 | 18422.5 | 21327 | 24695 | 14160 |

Each page is solved separately. A single 100,000-event window exceeded the default 50,000-event limit and returned `PARTIAL` with two locally selected events. The boundary matrix checked event, edge and byte limits. These measurements apply to the sparse fixture on a shared host. Tail latency varies across runs.
