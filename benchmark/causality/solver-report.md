# CPU solver measurements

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

[truth.cpp](truth.cpp) defines the expected edge sets independently of the solver. Its 19 synthetic cases cover scheduler dispatch, lock handoff, runnable work and rank phase propagation. Inputs omit explicit dependency edges. Negative controls vary identity, timing, host, epoch, membership evidence and operation descriptors. Every case also swaps the first and last observations and compares the serialized result.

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

Quota, lock and I/O service slices, pool capacity changes and joint interventions were exercised using deterministic CPU fixtures. Actual workload interventions for these policies remain unmeasured. Reference delay uses the complete critical duration and an explicitly configured baseline. Peer impact requires complete, non-overlapping device coverage. Amplification also requires a single root and positive reference delay.
