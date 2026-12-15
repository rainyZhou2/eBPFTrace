# CPU solver measurements

See the [M17–M21 acceptance measurements](#m17-to-m21-cpu-acceptance) for the current workload and evidence limits.

## Historical measurements from M6–M12

These measurements cover local CPU replay on LinuxKit 7.0.14 arm64 in Docker Desktop with 10 visible CPUs and 7.7 GiB of VM memory. The isolated build used GCC 14.2.0, C++20, `-O2 -DNDEBUG` and protobuf 33.4. The comparison used the same benchmark driver and compiler flags against commit `c37aebf` and the updated solver. Shared VM contention affects the timings.

## Reproduction

Build these targets in a Linux test build with the repository dependencies installed. The commands below use the configured build directory.

```sh
cmake --build . --target etrace_solver_benchmark etrace_truth_benchmark etrace_known_delay
./etrace_truth_benchmark
./etrace_solver_benchmark 10000 5
./etrace_solver_benchmark 100000 5
./etrace_solver_benchmark 1000000 5
./etrace_solver_benchmark 10000000 5 100000
for run in 1 2 3 4 5; do ./etrace_known_delay; done
```

## Bounded target extraction

Each page contains one two-event chain at the end of a stream of unrelated scheduler transitions. The driver checks the prerequisite ID, grade, lower bound, absence of an upper bound on truncated inputs, and deterministic first-page replay. The default solver limits are 50,000 events, 100,000 edges and 32 MiB of input. Oversized windows retain the two target events with a validated edge and report `PARTIAL`.

The ten-million-event workload uses **100 independent 100,000-event pages**, one target per page, with distinct event sequence numbers. The largest single in-memory window tested contains one million events. This measures sparse target extraction. Dense graph traversal, ClickHouse reads, collection latency and end-to-end diagnosis need separate tests.

Each sample sums monotonic elapsed time around `solve` only, excluding construction and verification. Each process performed one page of warmup and five measurement passes. Nearest-rank p95 equals the maximum of these five samples. Peak RSS includes the caller-owned protobuf fixture. The fixture column is process high-water RSS directly after populating it. The last two columns report process-level CPU and elapsed time for all five runs together, including setup.

| Events per pass | Median ms | p95 ms | Fixture KiB | Peak KiB | CPU s | Elapsed s |
|---:|---:|---:|---:|---:|---:|---:|
| 10,000 | 1.505 | 1.537 | 11,036 | 12,700 | 0.01 | 0.02 |
| 100,000 | 16.493 | 18.431 | 57,124 | 58,020 | 0.12 | 0.13 |
| 1,000,000 | 130.326 | 201.615 | 516,232 | 517,000 | 1.12 | 1.14 |
| 10,000,000 paged | 1,332.988 | 1,431.065 | 57,124 | 57,892 | 7.22 | 7.24 |

The previous solver completed the 10,000-event case in 1.298 ms median and 1.475 ms p95 with 12,560 KiB peak RSS. For every larger input it returned zero accepted events and zero edges, failing the evidence check. Its time to reject the input is excluded from like-for-like latency comparisons. In an earlier run the VM experienced an extended wall-clock pause. The table uses the subsequent paired run, with process elapsed time retained to expose similar anomalies.

Raw solver samples in microseconds, in execution order

```text
baseline 10000    1475 1290 1298 1292 1317
updated  10000    1528 1456 1479 1505 1537
updated  100000   15275 16493 16928 15643 18431
updated  1000000  129482 126375 130326 166941 201615
updated  10000000 1332988 1431065 1343082 1308040 1268081
```

## Labeled regressions

The original benchmark defined the expected edge sets independently of the solver. Its 19 synthetic cases cover scheduler dispatch, lock handoff, runnable work and rank phase propagation. Inputs omit explicit dependency edges. Negative controls vary identity, timing, host, epoch, membership evidence and operation descriptors. Every case also swaps the first and last observations and compares the serialized result.

| Metric | Result |
|---|---:|
| Semantic edge TP / FP / FN | 6 / 0 / 0 |
| Semantic precision / recall | 6/6 / 6/6 |
| Negative or incomplete cases with a false confirmation | 0/15 |
| Partial or truncated diagnoses, used as the unknown rate | 12/19 (63.16%) |
| Single observable root ranked first | 2/2 |
| Stable reordered reports | 19/19 |

These small, manually labeled fixtures are regression checks. They cannot establish field precision, recall or a production release threshold. The two rank events are synthetic. No GPU, NCCL or RDMA hardware was used.

## Intervention scope

[known_delay.cpp](known_delay.cpp) independently times a controlled single service with 48 samples per condition. It calibrates against a 10 ms reduction and tests a held-out 25 ms reduction. In five runs measured savings were 25.000583, 24.971021, 25.001021, 25.002229 and 25.082563 ms. The maximum absolute relative error was 0.330%. This experiment validates only the timed service.

The query path binds calibration to a diagnosis, graph revision, model version and the entire nominal intervention set. Standalone effects compare each isolated change to the original run. Marginal effects compare the joint run to the same run with one intervention removed. Both are model contrasts and can overlap. Sensitivity bounds vary the requested duration reductions on a fixed dependency DAG. Resource scheduling can change task order, so the solver declines duration ranges in that model. Capacity changes require a complete, explicitly declared non-preemptive FIFO pool with priority tie-breaking.

Quota, lock and I/O service slices, pool capacity changes and joint interventions were exercised using deterministic CPU fixtures. That run measured only the timer. Reference delay uses the complete critical duration and an explicitly configured baseline. Peer impact requires complete, non-overlapping device coverage. Amplification also requires a single root and positive reference delay.


## M17 to M21 CPU acceptance

The [trial records](cpu-20261215.jsonl) cover local arm64 LinuxKit on Docker Desktop, GCC 14.2, C++20, ClickHouse 24.8 and a temporary Kind control plane. Git references identify the source changes under test. The binaries were built in the working tree before the commits were finalized. The UI suite ran in local Chrome. No GPUs were used.

### Reproduction

Run the short gate in the existing Linux builder. Run the other commands on a disposable CPU host, one workload at a time. The application label path must be new. With no delegated cgroup subtree the application check explicitly reports the unavailable mechanisms.

```sh
make test-cpu-diagnosis
make test-known-delay
python3 -B benchmark/causality/cpu_truth.py /tmp/etrace-labels \
  --cgroup-root "$DELEGATED_CGROUP" --known-delay /build/etrace_known_delay
make test-cpu-scale
SCALE_LAYOUT=disjoint SCALE_WINDOWS=4 make test-cpu-scale
SCALE_WINDOWS=16 make test-cpu-scale
```

### Edge and root checks

[The 44 synthetic cases](truth.cpp) at `deb349c` delivered 12 expected semantic edges, zero extra edges and zero misses. Dispatch, lock and thread order each contributed one edge. Protocol fixtures contributed nine. All 38 cases without expected semantic edges avoided false confirmation. Quota, I/O, reclaim and TCP each contributed one verified observation and no serial work. All 44 reports remained identical under reordering. The four single-root labels ranked first. Partial or truncated results covered 28 of 44 cases, including deliberately incomplete inputs. These counts apply only to the labeled examples.

The [application controller](cpu_truth.py) checked normal, injected, unrelated and withheld-operation cases for all five mechanisms. Quota and reclaim required positive throttle and scan counters. The withheld case removes an observation offline. These checks compare workload records independently of the graph and do not contribute to solver accuracy. The kernel check at `92f9d81` separately replayed actual mutex events with a local monotonic clock, verified the specific owner's release and withdrew the semantic edge when the release was removed. The two-agent kernel test checked the host, thread generation and directed path from runnable work after release to a controlled protocol target. This establishes neither the cause of the full 400 ms hold nor a hardware impact.

Independent holdouts gave relative saving errors of 2.19% for a sleep and 5.62% for mutex contention (48 measurements per condition). A repeat gave 3.88% and 5.70% respectively. The quota trial used 50 ms of CPU demand and nine samples per condition. It predicted 100 ms and observed 101.801 ms saved, a 1.77% error. Each check applies a specified reduction to one calibrated service. Predictions for uncalibrated, production or joint interventions remain outside this evidence.

### Graph budgets

At `6e93732`, the fan-out/fan-in graph (1,058 events, 2,080 edges), repeated diamonds (145, 192) and shared-resource chain (1,024, 1,023) reproduced the analytical critical durations of 4, 97 and 1,024 ns. The gate checks cold, reused, reordered, duplicated and revised inputs and a prior destruction record. At the default event, edge and input limits the benchmark checked complete coverage. One extra event, edge or payload byte produced a deterministic partial result with a boundary reason and no upper duration. The 32 MiB budget counts per-event payloads. Protobuf framing makes the enclosing message larger. The dense edge test raised only the result cap to 128 MiB to isolate the edge limit. Matrix peak RSS was 201,632 KiB.

The sparse 10,000-event and 100,000-event cases had solver-only medians of 1.448 ms and 11.015 ms. Their p95 and p99 were 1.467 ms and 11.647 ms respectively. Peak RSS was 11,236 and 56,404 KiB. The larger input preserved only the two target events with a verified edge and a truncation boundary.

### End-to-end measurement

Each trial used two SDK agents, TLS ingest, one worker with a one-second poll interval, and Query. Each target covers 10,000 application events. Shared targets refer to the same input. Disjoint windows use separate senders and event ranges. The clock starts at the last server receive timestamp in each window and ends when Query returns the requested target and revision. The test checks the exact input and any capability records at the stored cutoff. It uses the slowest target per trial. Five trials give an observed median and a maximum for both nearest-rank p95 and p99. This sample cannot estimate production tail latency.

The submission-to-poll measurement includes API submission through the ClickHouse pending-query watermark. Worker histograms are differences in cumulative input, solve and publication times across a trial. Input time can include rechecks of earlier windows. Those totals cannot be summed to reconstruct individual request latency. Ingestion includes deliberate sender pacing. The 5 s gate applies after arrival.

| Workload | Ingest p50 ms | Submit to poll p50 ms | Arrival to Query p50 ms | Arrival to Query p95 / p99 ms |
|---|---:|---:|---:|---:|
| One target, 10k events | 2,736 | 502 | 679 | 967 / 967 |
| Four disjoint windows, 40k events | 10,239 | 941 | 1,378 | 1,928 / 1,928 |
| Sixteen targets sharing 10k events | 2,710 | 1,428 | 2,140 | 2,510 / 2,510 |

The initial sixteen-target series missed the gate twice, with a 5,235 ms maximum. The longest submission-to-poll delay was 4,676 ms. The storage query limits each job to half a batch. The original worker slept after each batch. With bounded additional polling at `e2b488b`, a matched run reached a maximum of 2,659 ms. The final series above used the stricter cutoff checks at `ae55257`. All series used the same 5 s threshold. Four disjoint windows had a higher maximum than the initial 1,441 ms. These short trials do not show a general speedup.

Two harness failures were excluded from timed series. A client initially exceeded the 20 requests/s Query limit. Shared polling now respects that budget. A later run returned 10,001 accepted observations for 10,000 application events. The original test omitted capability snapshots from its accounting. The revised check verifies application and capability counts separately against the stored cutoff. A dedicated storage regression verifies a mixed window. The failed run's database was ephemeral, so the extra row's type could not be confirmed retrospectively.

### Recovery and limitations

The archive includes seven trials each for delivery interruption, two synchronized replicas, and a Kind lease handoff. The first six used the publication logic at `f5c2eb4`, the last also included the polling change. All trials checked unique visible input/result pairs per revision. The last two additionally verified the exact cutoff and compared the publication hash to the lease in Kind. The seven control-plane reconnection to visible revision measurements had median 426 ms and p95/p99 6,302 ms. Lease expiry and reconnection have a separate budget from normal diagnosis latency. The pending gauge samples the last poll batch, so it cannot measure total queue depth.

The replica setup had a single Keeper. The experiments do not establish majority-loss tolerance, cross-region consistency, service-wide memory peaks, long-term capacity or production root accuracy. A separate storage test checks overlapping tenant IDs under backlog. Performance trials use a single tenant. See the [operator guide](../../docs/reliability.md) and [collector pressure comparison](../linux/README.md).
