# Two-job ingress and diagnosis benchmark

Build the Linux binary with `make build`. Run from the repository root on an isolated Docker host with the causality Compose images available.

```sh
ETRACE_FLEET_SCALE=1 FLEET_ROWS=300 FLEET_RATE=500 FLEET_RECEIVE_BATCH=8 test/e2e/causality/run.sh
ETRACE_FLEET_SCALE=1 FLEET_ROWS=5000 FLEET_RATE=0 FLEET_TRIALS=3 test/e2e/causality/run.sh
```

Two nonblocking SDK senders alternate jobs, each bound to a separate Agent. Both jobs share one Collector, ClickHouse, Worker and Query service. The client and services share a Linux VM clock. The original `ETRACE_SCALE` benchmark still measures one job spanning both Agents.

| Variable | Default | Meaning |
| --- | --- | --- |
| `FLEET_ROWS` | 1000 | Events per job per trial, 2 to 50,000 |
| `FLEET_RATE` | 1000 | Aggregate scheduled events per second, 0 for saturation |
| `FLEET_TRIALS` | 1 | Independent windows per job, 1 to 200 |
| `FLEET_RECEIVE_BATCH` | 1 | Maximum datagrams per receive call, 1 to 16 |
| `FLEET_QUEUE_CAPACITY` | 0 | Direct SDK send for 0, otherwise 1 to 65,536 preallocated latency records per job |
| `FLEET_SHARED_PID` | 0 | Set to 1 to share the two Agents’ and sender’s container PID namespace and require negotiated frames |
| `FLEET_MAX_AGE_MS` | 0 | Set to 1–1000 to enforce an age limit on buffered events |

Fixed schedules last at most 120 seconds. The producer skips slots delayed by more than the larger of 10 ms and one interval. It never retries a dropped send. A duration error above the larger of 1 ms and 5% of the nominal span fails the trial. Saturation has no rate target.

Archive the manifest, generation counters, per-job window records and final summary together. `sent` measures local socket submission. Independent observers check host identity, unique facts, normalized input and capability snapshots at the committed cutoff. They verify a single revision and poll Query every 125 ms. Arrival-to-query includes polling delay. PARTIAL diagnoses can pass the transport checks when the workload lacks causal evidence.

Missed slots, drops, receipt errors and observation failures fail the trial. Keep those trials in the denominator. The process exits nonzero if any trial fails. These measurements cannot establish multi-host capacity or availability.

With a queue, `attempts_per_second` and `enqueue_cost` measure the callback. Report the time through `drained_ns` separately. `admitted` counts queued records and `sent` counts successful socket submissions after draining. Neither measure includes the later database checks. A record rejected when full or discarded on expiry retains its position in the source sequence.

## Local replay of an archived CUPTI capture

Use a Linux `etrace` executable matching the local `etrace-cpp-builder` image, the cached ClickHouse 24.8 image and a recent archive in the format consumed by `test/ecs_gpu/replay`. Keep the original timestamps within the 24-hour Query window. Use a new private output directory for every attempt.

```sh
bash benchmark/fleet/run_local_replay.sh /path/to/linux/etrace /path/to/archive-directory full12e-0 bin/local-replay-01 --waves 32 --width 4
PYTHONPATH=benchmark/fleet python3 -B -m unittest test_local_replay
```

The runner shares an isolated loopback network between the database and test processes. It restarts the Collector, resubmits the same capture and compares stored identities and payload digests. It pauses a warm Worker, verifies queued requests, kills that process and checks publication after replacement. Every submission also checks an idempotent retry and a conflicting retry. The Worker uses four slots, cost scheduling, slot refill and up to four outstanding coalesced reads.

Choose 2–128 waves of 1–4 requests. The first wave measures recovery. Later waves measure closed-loop visibility including retries, serial polling and the client's rate limit. Keep `query/timeline.jsonl`, the per-request exports, the plan, image IDs and logs for each attempt. An interrupted run or missing result is a failed trial. The timing describes this single-host process drill only. A PARTIAL report can meet the delivery checks without establishing GPU impact, production capacity or cross-host availability.

## Distributed windows and failover on Linux arm64, 2026-12-29

The [window report](window-20261229.json) separates the initial run, the change to lease reuse, the later cross-worker calculation, and the queue trials. The [synchronous samples](window-reference-20261229.jsonl), [initial burst](window-burst-20261229.jsonl) and [final burst](window-burst-checked-20261229.jsonl) record one row per completed trial. The tests used containers on one Docker VM. They did not exercise independent hosts, zonal outages, a production retention interval or GPU workloads.

Build the Linux executable and tests first. The large-window script uses the local `etrace-cpp-builder` image and `etrace-build` volume, a private Kind cluster, kubectl and ClickHouse 24.8. Run from the repository root.

```sh
make build
make test
ETRACE_HA_SCOPE=services ETRACE_SHARD_HA=1 ETRACE_QUOTA_HA=1 sh test/e2e/causality/ha.sh
ETRACE_OUTAGE_SECONDS=120 ETRACE_FAILURES=1 test/e2e/causality/run.sh
ETRACE_MILLION=1 ETRACE_LARGE_HA=1 ETRACE_SHARD_HA=1 sh test/e2e/causality/ha.sh
ETRACE_LATE_BRANCH=1 ETRACE_MILLION=1 ETRACE_LARGE_HA=1 ETRACE_SHARD_HA=1 sh test/e2e/causality/ha.sh
ETRACE_FAN_IN=1 ETRACE_LATE_BRANCH=1 ETRACE_MILLION=1 ETRACE_LARGE_HA=1 ETRACE_SHARD_HA=1 sh test/e2e/causality/ha.sh
ETRACE_SCALE=1 SCALE_BUFFERED_BURST=1 SCALE_ROWS=10000 SCALE_TRIALS=200 test/e2e/causality/run.sh
ETRACE_TEST_DISTRIBUTED_ROUTES=1 ETRACE_SHARDED=1 test/e2e/causality/run.sh
ETRACE_TEST_DISTRIBUTED_ROUTES=1 ETRACE_REPLICATED=1 test/e2e/causality/run.sh
ETRACE_SCALE=1 SCALE_ROWS=10000 SCALE_TRIALS=200 SCALE_ALLOW_YIELD=1 SCALE_RETRY_BUDGET_MS=200 test/e2e/causality/run.sh
ETRACE_SCALE=1 SCALE_RECEIVE_BATCH=8 SCALE_ROWS=10000 SCALE_TRIALS=200 SCALE_ALLOW_YIELD=1 SCALE_RETRY_BUDGET_MS=200 test/e2e/causality/run.sh
ETRACE_SCALE=1 SCALE_LAYOUT=disjoint SCALE_WINDOWS=16 SCALE_WORKER_BATCH_LIMIT=32 SCALE_ROWS=1000 SCALE_TRIALS=5 SCALE_ALLOW_YIELD=1 SCALE_RETRY_BUDGET_MS=200 test/e2e/causality/run.sh
```

The long-chain fixture owns 1,048,576 events at 5 ns each. It requires two unique published revisions, full coverage of the late event, a different snapshot, a single changed leaf and exactly 5,242,880 ns on the target path. Of 256 partitions, 100 contain events. With an independent late event, committed leases fell from 515 to 104. One run per version measured 68.597 and 36.155 seconds for the initial publication and 52.220 and 7.306 seconds for the next revision. These numbers include takeover and polling. Each sample covers one layout.

The branch run suspends the initial owner after partial staging, confirms no visible result, and waits for a replacement to publish. The test then pauses both replacement workers. The original worker must reacquire ownership with a higher fencing token and recover the previous root from storage. The new event names an interior predecessor. The test requires a fresh witness at the cut, positive completion reuse and a single new leaf commit. The long-chain run used tokens 2 and 3, reused 124 completions and took 43.970 and 14.359 seconds. It used a 150-second task deadline.

The live-route checks create a synthetic progress ledger of 1,440 one-minute intervals. They check rejection with a missing interval and restore access after the hole is filled. The separate migration exercise checks actual routed rows and a reverse copy after two passes. This measures functional recovery only. A full TTL of continuous replication, authorization to shift live traffic and a rollback rehearsal on the intended topology are still required.

For multi-target runs set `SCALE_ROWS=1000 SCALE_TRIALS=5`, keep the 200 ms retry allowance, and combine `SCALE_WINDOWS=1|4|16` with `SCALE_LAYOUT=shared|disjoint`. Each trial contributes its slowest target. An early reference run shared the VM with builds and other stacks. It was stopped after 75 windows when 19 had exceeded 5 seconds, making the 200-window P95 gate unattainable. The shared and disjoint 16-target trials also exceeded that gate. The report retains those failures. A read-only comparison of the pending query with two ClickHouse threads and a fixed receive cutoff returned four jobs per read. The previous query took 2,933 ms between candidate reads of 589 and 173 ms. The tables were still receiving events. Use the full end-to-end rerun to evaluate the change.

The synchronous generator pauses for 2 ms after each ten submissions and allows at most 200 ms of backpressure per event in these runs. Two additional attempts stopped at zero-based inputs 2,282 and 6,924 after 44 and 5 completed windows. Each attempt used a private stack. The Docker host also served other processes. The buffered burst shares the PID namespace, submits as fast as possible to two 8,192-entry queues, and requires negotiated frames, independent cutoff counts and zero receipt failures. Its results are excluded from the paced reference.

The pending-work experiment found that 15 of 15 completed requests qualified for rechecking when new facts arrived for the same job. Grouping by source left all 15 candidates because capability reports were periodic. On another read of the same growing table, grouping by receive time narrowed 40 potential reviews to zero time overlaps. The resulting scheduler requires proof of continuous sequence coverage to apply this filter. It preserves the periodic recheck and broadens the search for context events, uncalibrated facts and uncertain coverage. Timings from concurrent builds and those from serial reruns are reported separately.

### Linux pressure-test build

The synthetic fan-in exercise uses 1,024 logical sources, 1,024 consecutive services per source, 32 intermediate joins and one final join. Each service or join costs 5 ns. The test checks all 1,024 tied roots and the analytical duration of 5,130 ns, including after the extra event names an internal predecessor on one branch. With 64 occupied leaves and two ownership transfers, the first revision of 1,048,609 events took 23.723 seconds and the second took 5.709 seconds. One partition changed. The new owner reused 1,032 completions. The test checked 68 committed leases, tokens 2 and 3 and exactly two visible revisions. These are CPU service dependencies. The test does not measure GPU collectives.

The pressure-test binary SHA-256 is `20cb567ea2783f735eaffdbb12d446fcd8ae094887705a1e1ab32472d363ad85`. The database suite ran the 39 tests skipped without a database. ThreadSanitizer and AddressSanitizer each ran the same 69 graph, solver and worker tests with matching Abseil and Protobuf instrumentation in an isolated build. GCC rejected a constant expression in the Abseil hash policy under UndefinedBehaviorSanitizer. The ASan run included UBSan for project sources except the four translation units recorded in the report. The application assembly excluded the vptr check because the isolated target omits the gRPC exporter. These tests do not cover the full gRPC process.

The [offline verifier](window_profile.py) accepts exactly 200 complete, ordered trial records, checks the two clocks, requires the original direct retry configuration or complete buffered queue accounting, and recomputes the original nearest-rank percentiles. Exit 2 means a malformed or incomplete sample set. Exit 1 indicates a latency miss. The 1.4 s target applies to paced delivery only.

```sh
python3 benchmark/fleet/window_profile.py benchmark/fleet/window-reference-20261229.jsonl
python3 benchmark/fleet/window_profile.py benchmark/fleet/window-burst-checked-20261229.jsonl
```

| 10,000 events per trial | Completed / planned | Retries | P95 / P99 last receipt to Query (ms) | P95 generation to Query (ms) | Trials above 5 s |
| --- | ---: | ---: | ---: | ---: | ---: |
| Buffered burst before filtering, concurrent builds | 200 / 200 | 2,039 | 6,744 / 7,776 | 8,009 | 29 |
| Buffered burst after filtering | 200 / 200 | 1,174 | 2,026 / 2,667 | 2,167 | 0 |
| [Direct, receive batch 1](window-direct-interrupted-20261229.jsonl) | 93 / 200 | 1,260 | 2,476 / 3,331 | 7,523 | 0 completed over 5 s |
| Direct, receive batch 8 | 200 / 200 | 243 | 2,565 / 6,080 | 9,633 | 4 |

The interrupted direct run hit backpressure at input 6,693 in the next trial. Its percentiles only cover completed windows. Both buffered runs independently verified two million unique application events at the cutoffs. They reported zero queue overflow, expiry, cancellation, send loss and receipt failures. The completed direct run used `SCALE_RECEIVE_BATCH=8`, kept the original pacing and 200 ms retry allowance, and reported PARTIAL for all 200 observation-only diagnoses. It passed the original 5 s P95 gate and missed the 1.4 s target. Neither change in tail latency can be attributed to one variable given the shared host.

| Layout | Worker batch limit | 1 target P95 (ms) | 4 targets P95 (ms) | 16 targets P95 (ms) |
| --- | ---: | ---: | ---: | ---: |
| Shared | 8 | 1,491 | 959 | 3,036 |
| Disjoint | 8 | 1,018 | 1,055 | 7,279 |
| Disjoint | 32 | Unmeasured | Unmeasured | 6,747 |

Each cell contains five trials. With this sample size P95 equals the maximum. The default batch limit yielded one slow trial at 16 disjoint targets. Its maximum submission-to-cutoff delay was 5,055 ms and persistence across 16 reports totaled 2,897 ms. Those times can overlap. Raising the batch limit alone failed to meet the gate and the median increased to 5,536 ms. The first attempt with limit 32 exited before generating events due to a missing test configuration mount. The report records that failure separately. Defaults remain unchanged.


### Follow-up checks

The two-job rerun with the pressure-test binary covered 96 windows in 48 trials. It verified 451,800 events at cutoff with no failed trials, expiry, send loss or receipt errors. The 250 ms age-limit case sent 150,000 events across 15 bursts. The slowest of those drains took 98.827 ms. Each queue could hold its entire burst. The route check verified 13 and 12 rows on separate physical shards and all 25 rows on a second replica in a separate stack. A Kubernetes Lease disconnection took 1.703 seconds to recover. The two-Collector quota test checked expiry in isolation and recovery.

In a separate failure trial the Collector stopped for 120 seconds, one Agent was killed after persisting a fact and ClickHouse restarted. The persisted fact appeared after 132.740 seconds, including the outage. The Agent that remained alive still saw connection refusal during delivery retries. Its new transfer did not appear within the original 45-second limit. The follow-up build caps gRPC reconnect backoff at five seconds and sets the DNS re-resolution minimum interval to five seconds. It leaves delivery backoff, jitter and RPC deadlines unchanged. Both native and OTLP clients use this channel policy.

Both reruns saw the buffered event after restart, at 129.901 and 129.953 seconds from capture. The surviving Agent delivered a new transfer within 24.095 and 12.925 seconds. The first run also verified the revised result and publication digests. The second timed out waiting for both late-rank skew fields after the transfer had arrived. No observation of that run establishes which stage delayed the revision. The harness now records the rank's two phase times separately from its published diagnosis and emits the count and revision on a timeout.

The same build repeated the 1,024-source run during concurrent compilation. With the 150-second task limit it took 104.571 seconds initially and 20.217 seconds for the late revision. It still returned 1,024 tied roots, 5,130 ns, one changed leaf, 1,032 reused completions and two visible revisions. The default 16-target disjoint workload with other containers on the VM failed the 5 s gate in four of five trials. Its slowest trial took 8,794 ms from last receipt to Query and its longest submission-to-cutoff delay was 6,675 ms.

### Bounded Worker concurrency

The [two-job records](window-queue-20261229.jsonl) cover both PID layouts, the 250 ms age limit and the paced profile on the pressure-test build. Each manifest starts a new group with its own trial index. The [16-target records](window-parallel-20261229.jsonl) compare one and four execution slots on build `9e61b51805151998f10999f62cca61039250fa8af64fa7ad75776aaa83e8f5cd`. The slot limit applies within one polling batch. Each slot has a private solver and each diagnosis keeps its own lease. The next poll waits for all slots to finish.

```sh
for n in 1 4; do
  SCALE_WORKER_CONCURRENCY="$n" SCALE_WORKER_BATCH_LIMIT=8 ETRACE_SCALE=1 SCALE_ROWS=1000 SCALE_TRIALS=5 SCALE_ALLOW_YIELD=1 SCALE_RETRY_BUDGET_MS=200 SCALE_LAYOUT=disjoint SCALE_WINDOWS=16 test/e2e/causality/run.sh
done
```

| Execution slots | Trials | Reports | Median / P95 last receipt to Query (ms) | P95 submission to cutoff (ms) | Trials above 5 s |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 5 | 80 | 2,711 / 6,866 | 4,200 | 1 |
| 4 | 5 | 80 | 1,794 / 2,853 | 1,402 | 0 |

Each trial checked 16,000 events across 16 independent windows. These observation-only inputs yielded 160 partial diagnoses. The two runs used the same build and load settings in sequence while two other test stacks were in a planned outage. Each P95 is a five-trial maximum. Leave `graphWorker.taskConcurrency` at 1 until per-pod memory, ClickHouse concurrency and tail latency have been validated for the intended workload. The test suite passed 528 C++ tests, seven causality tests and 39 additional ClickHouse tests. The isolated TSan and ASan runs each passed 71 tests, with the UBSan exceptions listed above.

The same build repeated both 120-second outages. The two persisted events were independently visible after 131.042 and 131.076 seconds including the outage. The surviving Agents produced a visible transfer after 12.957 and 22.327 seconds. The two late phases matched the original timestamps and the resulting revised reports were visible after 1.414 and 1.035 seconds. Each test also checked publication digests and preservation of the initial revision. The earlier late-rank timeout remains unexplained.

On the same build the 1,048,609-event test with two forced changes of owner measured 39.367 seconds to revision 1 and 9.214 seconds from the late event to the next revision. The test observed 68 lease commits, tokens 2 and 3, one changed leaf, 1,032 completion reuses and the expected 5,130 ns path. Queue tests overlapped this run. The SDK suite ran 235 tests including real replay and HTTPS, with 225 passes and 10 environment-dependent skips.

[The integrated queue run](window-queue-integrated-20261229.jsonl) verified 451,800 events in 96 windows, with no expired events, queue overflow, cancellation, missed slots, send loss or receipt failures. There were 4,087 retries. The 250 ms age limit was exercised with negotiated frames in a shared PID namespace. That profile's longest drain was 113.106 ms. In separate PID namespaces with no age limit, drains reached 1,057.806 ms. Enforcing 250 ms there may expire queued events. The sender queue is volatile. The durable recovery check begins after Agent persistence.

The service test observed quota expiry during isolation, two restored Collector grants and an independent probe budget. A new owner published the late revision 0.872 seconds after the test released the partition. The revision, cutoff and digest agreed with the Kubernetes Lease commit.

On the integrated build the two-shard run found 17 distinct v1 rows in the last 30 seconds and verified 15 and 2 locally placed rows. The separate replicated run found 15 distinct v1 rows in its own interval and verified all 15 on the second replica. Each test ran migration twice, checked the reverse copy and exercised the live-route gate. Counts refer to separate time ranges on independent stacks.

Keep the large-window and live-route switches off for general rollout. The direct single-datagram run is incomplete, the paced batch-eight P95 missed 1.4 seconds, and the earlier timeout is unresolved. Full distributed folding requires fixed service costs and explicit ALL prerequisites. The test did not certify general mixed-protocol folding, cross-window source watermarks or multi-host failover.

## Combined verification on Linux arm64, 2026-12-29

The [final run](verified-20261229.jsonl) includes the socket replacement guard and the distributed changes. The [takeover record](takeover-20261229.json) uses the same binary. Each saturation run submitted 5,000 events per job with 8,192 slots, one datagram per receive call and two alternating jobs. Median elapsed time starts at first submission and ends after both senders close.

| Transport | Event age limit | Trials | Events verified at cutoff | Expired | Retries | Elapsed (ms) |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| JSON | none | 15 | 150,000 / 150,000 | 0 | 932 | 130.36 |
| Batch | none | 15 | 150,000 / 150,000 | 0 | 61 | 20.15 |
| Batch | 250 ms | 15 | 150,000 / 150,000 | 0 | 69 | 19.99 |

Three open-loop trials verified 1,800 more events. All 96 job windows passed the cutoff check. Other test containers shared the VM during portions of the run. Timings describe these trials only. The batches fit in the queues. No durable queue or host failure guarantee follows from these numbers.

The combined Kind test used two Collectors and two Worker identities. One Collector lost access to the control plane, returned 503 after its grant expired and recovered readiness on reconnect. The other stayed ready. After a separate Worker API partition, the next revision appeared 2.519 s after reconnect, including polling. Two frozen plans, four shard receipts and three staged outputs were checked. The two Worker identities ran in succession, so this test establishes takeover and does not measure simultaneous shard throughput. The kernel capture phase requires a separate host with the relevant privileges and was excluded from this run.

The separate ClickHouse check used one physical shard and two replicas. Replaying the same receive-time slice twice left 13 rows with valid batch references on the second replica in each of the shadow and reverse-copy tables. A separate run used two physical shards with one replica each and 64 virtual buckets. The shards held 9 and 4 rows. Each row matched the bucket and physical placement rule, and all 13 rows reached the isolated recovery table. Both runs kept v1 authoritative. Neither tested simultaneous loss of a physical shard and its replicas.

Run `ETRACE_REPLICATED=1 test/e2e/causality/run.sh` for the replica test and `ETRACE_SHARDED=1 test/e2e/causality/run.sh` for the two-shard test. The optional `ETRACE_SHARD_HA=1` and `ETRACE_QUOTA_HA=1` switches extend the first phase of `test/e2e/causality/ha.sh`. The full script also exercises kernel capture and requires the documented isolated Linux setup.

## Worker takeover on Linux arm64, 2026-12-29

The [Lease and publication records](lease-20261229.json) capture two runs of the Worker phase of [ha.sh](../../test/e2e/causality/ha.sh) with Kind v0.31.0 and Kubernetes v1.35.0. All containers shared one VM. The original Worker was paused after publishing revision 1. During isolation from the Kubernetes API, the replacement had pending work and Query stayed at revision 1. From the reconnect request to Query observing revision 2 took 834.07 ms and 433.87 ms, including polling. After the replacement was killed and the original resumed, both revisions remained readable and unchanged.

Each revision had one input variant. The visible revisions, cutoffs and publication digests matched the Kubernetes Lease records. The revised publication required a fencing token of at least 2. These runs did not test the Collector probe lease, loss of the VM or outage of a Kubernetes control plane.

The first local builder had a ClickHouse client without OpenSSL. The second build linked the pinned clickhouse-cpp 2.6.2 with the repository patches and OpenSSL enabled. Both takeover runs used the Compose database configuration. A separate `make test-fleet-query` verified ClickHouse certificate and hostname checks, migration and HTTPS authorization on the second build.

## Queue saturation regression on Linux arm64, 2026-12-29

[Raw records](burst-20261229.jsonl) cover one Linux VM and two jobs with 5,000 events each, 8,192 slots per job, no pacing and one received datagram per syscall. Times are medians across 15 trials per row, including submission and shutdown of both senders. The shared PID overlay does not expose host PIDs.

| Path | Age limit | Verified events | Expired | Retries | Start to drain (ms) |
| --- | --- | ---: | ---: | ---: | ---: |
| JSON, separate PID namespaces | none | 150,000 / 150,000 | 0 | 1,708 | 165.05 |
| Negotiated batch | none | 150,000 / 150,000 | 0 | 107 | 20.84 |
| Negotiated batch | 250 ms | 150,000 / 150,000 | 0 | 99 | 19.62 |

Three additional 500/s trials verified 1,800 events. The checks use database facts and pinned windows. Separate namespaces may prevent the Agent from authenticating stream receipts. These bursts fit in memory and do not exercise sustained overload or a host crash.

```sh
ETRACE_FLEET_SCALE=1 FLEET_RATE=0 FLEET_ROWS=5000 FLEET_TRIALS=15 FLEET_QUEUE_CAPACITY=8192 FLEET_RECEIVE_BATCH=1 FLEET_SHARED_PID=1 FLEET_MAX_AGE_MS=250 test/e2e/causality/run.sh
```

## Earlier bounded SDK queue on Linux arm64, 2026-12-29

The [queue trial records](latency-20261229.jsonl) cover saturation rounds on a shared LinuxKit VM with ClickHouse 24.8. Each row summarizes three trials of 5,000 events per job, using one datagram per Agent receive call. The first binary digest was not recorded. The second round included the transport size guard and worker cleanup changes, with SHA-256 `065e0d224181c14889a15a1715de84cdf6076cee261987cbf9ab98eb8dc8fef8`. The split and reverse rounds used the first Worker takeover build after separating session startup from control and adding the transport check before session replacement.

| Round | Slots per job | Local sends / attempts | Dropped | Worker retries | Failed trials | Callback P99 (µs) | Start to drain (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| First | 0 | 29,155 / 30,000 | 845 | 0 | 3 / 3 | 15.04 | 78.17 |
| First | 8,192 | 30,000 / 30,000 | 0 | 93 | 0 / 3 | 1.29 | 124.13 |
| Second | 8,192 | 30,000 / 30,000 | 0 | 98 | 0 / 3 | 1.29 | 119.93 |
| Second | 0 | 29,076 / 30,000 | 924 | 0 | 3 / 3 | 14.83 | 77.37 |
| Split | 0 | 28,700 / 30,000 | 1,300 | 0 | 3 / 3 | 20.58 | 78.85 |
| Split | 8,192 | 21,282 / 30,000 | 8,718 | 524 | 2 / 3 | 3.17 | 271.55 |
| Reverse | 8,192 | 30,000 / 30,000 | 0 | 89 | 0 / 3 | 1.88 | 127.53 |
| Reverse | 0 | 29,277 / 30,000 | 723 | 0 | 3 / 3 | 14.83 | 76.58 |
| OpenSSL | 0 | 28,971 / 30,000 | 1,029 | 0 | 3 / 3 | 19.50 | 76.80 |
| OpenSSL | 8,192 | 30,000 / 30,000 | 0 | 156 | 0 / 3 | 1.29 | 124.34 |

The OpenSSL round used the second Worker takeover build with the same Compose database configuration. The last two columns are medians of per-trial values. Callback time covers a socket send in direct mode or local admission in buffered mode. Drain time includes submission and worker shutdown for both jobs. All direct trials ended with incomplete generation. Thirteen of fifteen buffered trials passed both job cutoff checks and returned PARTIAL diagnoses. Fixed-rate checks used 4,096 slots and receive batch 8. They reached 500.73, 500.46 and 500.44 attempts/s and verified all 600 events each.

Each queue could hold the entire per-job burst. In the split round, 8,677 records expired under the 250 ms age limit and 41 sends failed. No queue overflow or receipt error occurred. Across the five builds or runs, direct mode missed 4,821 of 150,000 attempts and buffered mode missed 8,718 of 150,000. The measurements do not isolate the cause of the drain-time variation. The shorter callback time does not establish a capacity improvement. Keep buffering opt-in and monitor expiry, retries, receipt errors and cutoff counts before expanding a rollout.

```sh
for queue in 0 8192 8192 0; do
    ETRACE_FLEET_SCALE=1 FLEET_RATE=0 FLEET_ROWS=5000 FLEET_TRIALS=3 \
        FLEET_QUEUE_CAPACITY="$queue" FLEET_RECEIVE_BATCH=1 test/e2e/causality/run.sh
    echo "capacity=$queue exit=$?"
done
ETRACE_FLEET_SCALE=1 FLEET_RATE=500 FLEET_ROWS=300 FLEET_QUEUE_CAPACITY=4096 \
    FLEET_RECEIVE_BATCH=8 test/e2e/causality/run.sh
```

## Earlier receive batch measurements on Linux arm64, 2026-12-29

The [trial records](ingress-20261229.jsonl) include both saturation rounds on a single LinuxKit 6.12.76 VM with ClickHouse 24.8. Each saturation trial scheduled 5,000 events per job without pacing. Each row below aggregates three trials. Attempt rates and send P99s are medians of the three per-trial values. The initial run predates the cutoff cross-check. Both rounds ran batch 1 first and batch 8 second.

| Round | Batch | Local sends / attempts | Dropped | Failed trials | Attempts/s | Send P99 (µs) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Initial | 1 | 29,109 / 30,000 | 891 | 3 / 3 | 125,498 | 37.916 |
| Initial | 8 | 29,455 / 30,000 | 545 | 3 / 3 | 128,733 | 16.625 |
| Final | 1 | 29,490 / 30,000 | 510 | 1 / 3 | 136,424 | 10.667 |
| Final | 8 | 29,180 / 30,000 | 820 | 3 / 3 | 134,945 | 28.417 |

The final fixed-rate trial ran at 500.45 attempts/s against a target of 500 with batch 8. All 600 events were observed at the two committed cutoffs. Both reports were PARTIAL. The two observed arrival-to-query times were 798.45 and 753.31 ms. The final binary was built from the working tree based on `1de3064`, with SHA-256 `8d30ee15b02b6a4dcf82c2a6cc1649b5dfdf65bff9f9e947d585e23cdf920bc6`. The initial binary digest was not recorded.

In a separate single-process check, `etrace_solver_benchmark 10000 25` ran in ABBA order twice against the base and candidate, using the same Release compiler flags. Each build had 100 verified samples with one dependency edge. Base and candidate medians were 1,676.5 and 1,702 µs, P95 values were 1,917 and 1,812 µs, and maximum reported RSS was 14,532 and 14,404 KiB. This sparse workload exercises the default solver with partition comparison disabled.

Both saturation rounds lost events at the sender and the direction of the batch-size effect reversed. Keep batch 1 as the default. Measure sender queue pressure, Agent drain rate and downstream writes independently before raising limits. These trials do not justify distributing the solver or promoting a new write path.
