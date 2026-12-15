# Linux pressure measurement

Build the optional `etrace_linux_pressure` target with the same CMake settings as the kernel tests. Run the script from the repository root on a disposable Linux host with Docker, kernel BTF, cgroup v2 and the builder image. Each container runs with host PID visibility and privileged BPF permissions. Network access is disabled. The executable attaches exclusively to its own child. Each trial gets a fresh container capped at 0.50 CPU and 256 MiB. It does not change host sysctls.

```sh
docker run --rm -v "$PWD:/src:ro" -v etrace-build:/build etrace-cpp-builder \
  cmake --build /build --target etrace_linux_pressure
benchmark/linux/run.sh > /tmp/linux-pressure.ndjson
python3 benchmark/linux/summarize.py --gate < /tmp/linux-pressure.ndjson
```

The harness rotates the starting mode for six rounds by default. Set `CYCLES` to change the number of rounds and `BUILD_VOLUME` for an isolated build. Control runs without attaching BPF. Baseline enables scheduler collection. Targeted enables each configurable group with a 50,000 event/s limit. Unavailable groups are printed to stderr. Each measured child pins itself and a peer to one allowed CPU. After warming the arithmetic loop, both threads run 600 fixed computations each. The primary thread touches fresh anonymous pages, synchronizes ten anonymous temporary file writes and yields on every iteration. Both threads share an initialized mutex, which the peer periodically holds while asleep.

The child reports its own work checksum, elapsed time and primary loop latency. Throughput counts primary operations over the full two-thread makespan. The collector measures its process CPU during the workload, its peak RSS including startup and the change in cgroup `nr_throttled`. Startup and kernel link teardown are outside the latency window. A counting sink consumes decoded facts without storage or network. A failed workload, reported source gap or missing scheduler output invalidates the comparison.

## Five-way CPU comparison

Each cycle rotates through control, baseline, single, adaptive and targeted. Single enables only pthread mutex capture. Adaptive sends the same mutex gap through plan selection, local authorization and the controller. It samples process CPU, map bytes, ring saturation and available runtime statistics during the workload and withdraws the plan afterwards. Both narrow modes must observe all 1,200 acquisitions in every trial. Scheduling affects contention, so observed handoffs are reported separately. Each acquisition is a decoded fact. The benchmark does not score whether a particular release caused a wait.

The gate requires six or more equal rounds, identical checksums, no reported gaps, scheduler records, and sampled adaptive cycles. Median baseline throughput loss must stay within 2%, its p99 increase within 3%, and narrow capture loss within 5%. The full stress group is reported separately. Use `--legacy` only to read archived three-way samples. Missing BPF statistics are null. Ring saturation is the last sample, map bytes are allocated payload capacity and RSS is collector high-water memory. The separate Compose scale test measures acknowledged payloads.

### M19 measurements on 2026-12-15

Docker Desktop ran LinuxKit arm64 under the limits above. Each column compares the median with its own control. The [original trials](20261215-baseline.jsonl) use `956647a`. The [intermediate trials](20261215-preliminary.jsonl) predate per-trial acquisition counts and periodic controller checks. The [final trials](20261215-verified.jsonl) use the collector changes in `7967f1d` and harness in `cc1e7bc`. All three series contain six fresh containers per mode. Use `--legacy` for the original file and `--gate` for the final file. The intermediate format lacks the coverage fields required by the gate.

| Mode | Original ops/s | Intermediate ops/s | Final ops/s | Final throughput change | Final p99 change | Maximum collector RSS KiB |
|---|---:|---:|---:|---:|---:|---:|
| Control | 466.67 | 450.96 | 457.43 | — | — | 16,660 |
| Baseline | 448.36 | 436.64 | 468.34 | +2.39% | +1.37% | 16,600 |
| Single | — | 433.36 | 435.10 | −4.88% | +2.20% | 16,704 |
| Adaptive | — | 443.11 | 443.17 | −3.12% | +4.09% | 14,924 |
| All available | 434.60 | 405.07 | 428.04 | −6.42% | +4.58% | 16,440 |

Baseline missed its throughput limit in both earlier series (−3.92% and −3.17%). The final series met the baseline and narrow thresholds. The sign change shows how much this short workload varies. The all-probe stress loss exceeds the 5% narrow threshold. Avoid enabling all groups routinely. The gate compares unrounded medians, then rounds for display.

Both narrow modes recorded 1,200 acquisitions in every final trial and three matched handoffs over six trials. Adaptive completed 38 policy checks. All modes had zero reported gaps. The workload does not label the exact number of contended handoffs, so acquisition coverage cannot establish handoff recall. The kernel lacked `do_numa_page`, BPF runtime statistics were disabled and kernel runtime remains unknown. The maximum reported map payload was 5,734,524 bytes. No host sysctl changed.

## Earlier three-way validation on 2026-12-15

The Release build based on c37aebf used GCC 14.2, C++20 and `-O3 -DNDEBUG` on a Docker Desktop ARM64 LinuxKit 7.0.14 VM with ten virtual CPUs. Other test containers were stopped. All 18 checksums were 18357833043449758095. Results are medians of six independent containers per mode. Latency changes compare the median of each trial's p99 with the corresponding control statistic.

| Mode | Ops/s | Throughput change | p50 µs | p95 µs | p99 µs | p99 change | Target CPU ms | Collector CPU ms | Collector RSS KiB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Control | 480.82 | — | 551.92 | 4008.61 | 50995.20 | — | 641.90 | 0.07 | 14496 |
| Baseline | 467.86 | −2.70% | 559.04 | 4051.30 | 51925.10 | +1.82% | 658.19 | 4.12 | 14712 |
| Targeted | 427.75 | −11.04% | 578.02 | 4210.50 | 53008.40 | +3.95% | 704.36 | 16.75 | 14648 |

**Both modes missed the throughput targets** of at most 2% loss for baseline and 5% for targeted capture. Baseline p99 stayed inside the 3% target. These limits apply to this controlled workload. The targeted run enables all available groups simultaneously. Keep it time-limited and measure a narrower plan before rollout.

The source reported zero gaps. Targeted trials produced 47,053 facts, including 1,517 adjacent competitor observations, 101 CFS intervals, 137 quota overlaps, 4,058 fault intervals, 60 block requests, 17,581 interrupt intervals and three lock handoffs. The NUMA fault hook was unavailable on this kernel. No synchronous bio waits or direct reclaim intervals were observed.

### Six-round measurements in run order

| Mode | Ops/s | p99 µs | Throttle increments | Events | Gaps |
|---|---:|---:|---:|---:|---:|
| control | 494.84 | 50405.4 | 12 | 0 | 0 |
| baseline | 441.796 | 53467.5 | 14 | 1653 | 0 |
| targeted | 404.885 | 53004.9 | 15 | 7838 | 0 |
| baseline | 474.768 | 51542.8 | 12 | 1588 | 0 |
| targeted | 439.802 | 53011.9 | 13 | 7775 | 0 |
| control | 503.53 | 51047.5 | 12 | 0 | 0 |
| targeted | 437.047 | 51402.8 | 14 | 7756 | 0 |
| control | 466.803 | 52841.9 | 13 | 0 | 0 |
| baseline | 478.786 | 50738.8 | 13 | 1526 | 0 |
| control | 463.538 | 50377.7 | 13 | 0 | 0 |
| baseline | 470.742 | 51851.8 | 13 | 1673 | 0 |
| targeted | 432.188 | 54083.7 | 14 | 7742 | 0 |
| baseline | 436.802 | 53213.7 | 14 | 1744 | 0 |
| targeted | 420.328 | 54413.7 | 14 | 7893 | 0 |
| control | 498.626 | 50942.9 | 12 | 0 | 0 |
| targeted | 423.315 | 52861.1 | 14 | 8049 | 0 |
| control | 452.129 | 52538.8 | 13 | 0 | 0 |
| baseline | 464.975 | 51998.4 | 13 | 1558 | 0 |

## Earlier three-round measurement on 2026-12-15

Local ARM64 LinuxKit 7.0.14, ten virtual CPUs, GCC 14.2 with C++20 and -O3, Clang 19.1.7 BPF, libbpf 1.7. The private build used the current Linux collector on top of c37aebf. All nine checksums were 18357833043449758095. No source gap was reported. The NUMA fault hook was unavailable. Values are medians of three trials, including the median of per-trial percentiles.

| Mode | Ops/s | p50 µs | p95 µs | p99 µs | Target CPU ms | Collector CPU ms | Peak collector RSS KiB |
|---|---:|---:|---:|---:|---:|---:|---:|
| Control | 457.96 | 539.67 | 4043.25 | 50692.30 | 664.66 | 0.08 | 14328 |
| Baseline | 451.22 | 549.75 | 4192.00 | 52977.30 | 656.06 | 10.62 | 14612 |
| Targeted | 417.64 | 562.50 | 4439.46 | 53454.00 | 695.27 | 36.30 | 14612 |

Median throughput changed by −1.47% with baseline capture and −8.80% with targeted capture. These short local runs support no performance guarantee. The 62 targeted cgroup throttle count increments, 84 per-queue throttle intervals and 104 per-thread overlaps have different scopes. Multiple runnable threads can overlap one interval. Targeted collection recorded 27,875 facts including 1,144 adjacent competitor observations, 2,028 fault intervals, 30 block requests, 10,560 interrupt intervals and seven verified lock handoffs. No synchronous bio wait or reclaim was observed. Independent memory pressure, ancestor throttling, network loss and production kernel validation remain separate exercises.

### Individual measurements in run order

One targeted run dropped to 191.445 ops/s with 33 throttle increments. It is included in the comparison. The small sample and this variability prevent isolating a stable probe cost.

| Mode | Ops/s | p99 µs | Throttle increments | Events | Gaps |
|---|---:|---:|---:|---:|---:|
| control | 435.751 | 46854.1 | 14 | 0 | 0 |
| baseline | 451.216 | 53206.6 | 13 | 3139 | 0 |
| targeted | 417.643 | 52843.0 | 15 | 9602 | 0 |
| baseline | 459.028 | 48976.0 | 13 | 2854 | 0 |
| targeted | 435.659 | 53454.0 | 14 | 7539 | 0 |
| control | 473.589 | 51225.1 | 12 | 0 | 0 |
| targeted | 191.445 | 62903.6 | 33 | 10734 | 0 |
| control | 457.965 | 50692.3 | 13 | 0 | 0 |
| baseline | 430.602 | 52977.3 | 14 | 1792 | 0 |
