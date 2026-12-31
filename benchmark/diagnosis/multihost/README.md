# Multi-host trials

Use Python 3.9+ on a dedicated, expiring scheduler allocation. These scripts do not allocate machines, discover credentials or inject faults into a running job. A host or GPU claim requires corroboration from the allocation, an independent node monitor and the measured application. A missing monitor, owner, artifact, member or clock bound prevents full acceptance.

```sh
python3 benchmark/diagnosis/multihost/plan.py allocation.json workload.json /allocation/attempt --timeout 900
python3 benchmark/diagnosis/multihost/launch.py allocation.json /allocation/attempt --adapter /opt/lab/scheduler-adapter
python3 benchmark/diagnosis/multihost/collect.py /allocation/attempt
python3 benchmark/diagnosis/multihost/observer.py /observer/feeds /allocation/attempt/manifest.json
python3 benchmark/diagnosis/multihost/evaluate.py /allocation/attempt /observer/feeds/observations.json
```

## Workload and scheduler

The private mode-0600 allocation uses `version=1`, `isolated=true`, `automatic_expiry=true`, `expires_ns`, `tenant`, `job_id`, `allocation_id`, `authority`, `observer`, `rollback`, permitted `modes`, `workload_digest`, `adapter_digest`, `max_capture_bytes`, `max_clock_error_ns`, `ranks` and `groups`. Use SHA-256 over the workload encoded by `assurance.encoded` and over the exact installed adapter executable. The scheduler owns enforcement of authorization, isolation, revocation and automatic expiry. Reserve independent storage and instrumented device controls separately. The workload includes `stage` H0–H6 or G0–G5, `mode`, `strategy`, `warmup`, `steps`, `delay_step`, `workload_seed`, `truth_version`, `injection`, `delay_ms`, `target_ranks` and the `job` shape from the [scale plan](../../fleet/scale-v1.json). Controls have no delay or targets and use `injection=none`. Delays require separate `allow_test_hook=true` authorization. Keep this registration and the observer inputs inaccessible to the analysis account.

Each launch creates its own manifest, inventory and rendezvous IDs. Invoke the locked executable once per node per phase with one JSON object on stdin and a bounded JSON response on stdout. `launch.invoke` defines the response checks. Prepare confirms host, permission, clock, space and capability. Arm reserves through the exact deadline. Capture must return after starting the local worker so the site can start other hosts without an added training barrier. Seal waits for the native recorder and reports file digest and length. Collect transfers only preapproved evidence. Close must restore state even if preparation failed. Preserve the receipts and independent recovery record before another trial.

A site adapter may launch `rank_worker.py ALLOCATION MANIFEST OUTPUT` under `torchrun`. The H2 worker requires DDP on two hosts with two GPUs per host. G0 through G5 require 1, 2, 8, 32, 64 or 128 hosts respectively, eight GPUs per host and an independent device monitor. These stages support DDP, FSDP and tensor parallel training. All launches require NCCL, ordered CUDA UUIDs, the scheduler's master address and port, and the registered rendezvous ID. Each rank verifies the boot ID, GPU UUID, PCI BDF, NUMA node and NIC.

Register one `world_all` group. For TP, supply equal-width `tp` groups partitioning the world. The width must divide 256. When several tensor replicas exist, `dp` groups must join the corresponding shards across replicas. The worker constructs all subgroups in the same order and verifies local membership. It measures step time and host hook intervals for `none`, `data_ready`, `compute_complete` (return from backward), and TP-only `before_collective`. Device progress, pipeline parallelism, dedicated storage, transport failures and independent clock evidence require site instrumentation. Worker success alone cannot satisfy the tier review.

## Evidence

* The expected `inventory.json` contains run, attempt, tenant, job, authority, ranks and actual groups. Each rank declares its zero-based rank and local rank, `node_uid`, `boot_id`, `device_uuid`, `generation`, `nic`, `numa`, `pci_bdf`, `exclusive=true`, `mps=false` and no partition. A group contains a unique `group_uuid`, `membership_epoch`, `kind` and the exact rank list. The `world_all` group covers the whole attempt.
* `group_membership.jsonl` supplies one observation per rank containing its attempt scope and the monitor and workload placement records, distinct sources, matching host process IDs and birth times, unique event sources, groups, submission and final consumption. See `membership_check.membership`. Do not infer expected members from collected files. Publish verified archives as `node-N.etrace` in sorted node UID order, with N starting at zero.
* `cut.json` fixes both IDs, `begin_ns`, `end_ns`, `cutoff_ns`, `clock_domain` and expected `sources` with `source` and `epoch`. `clock.jsonl` supplies the same keys, sync and continuity flags, closed watermarks, sample ages, durable/last sequence, receipt times and normalized `start_latest_ns`, `end_earliest_ns`, `gaps`. The replay intersects conservative bounds and subtracts all gaps. Unknown coverage never becomes a precise order.
* `root.json` fixes the plan digest, revision, expected leaves with owner fences and predecessor lists, the expected digest of the map from leaf ID to result digest, and independently generated full and partition semantic digests. `leaf_receipts.jsonl` adds per-leaf event, edge, byte and gap accounting. The audit checks these receipts and bounds. A full re-solve must be performed independently.
* The three `reference_observer.Feed` roles use distinct write channels with the same trial, attempt and operation. Set `replay_digest` to the pinned configuration digest. Use the existing monitor before/after records. Emit one independent workload `reference` per rank with `consumed`, `measured`, `effect_ns` and `noise_ns`. The diagnosis feed emits `claim` rows with `rank` and `level`. The scorer checks exposure against measured effects and clock uncertainty. An injected delay can be completely masked.

`membership_check.py PLAN DIRECTORY`, `cut_replay.py CUT CLOCK` and `receipt_diff.py PLAN ROOT RECEIPTS` can be run independently. Each attempt is one repetition. Pair independent launches by stratum using [the scale report](../../fleet/SCALE.md). Every report keeps release authorization disabled.

## Paired DDP measurements

Use a dedicated allocation and register three distinct runs with fresh run and attempt IDs. Keep placement, group membership, seed, versions, warmup, steps and monitoring mode fixed. Set `synchronized_steps=true`, `injection=none`, `delay_ms=0`, `target_ranks=[]` and `delay_step=0`. Select `gradient_as_bucket_view=false` for baseline, true for treatment and false again for rollback. The option changes only the benchmark's DDP wrapper. Every synchronized step starts after a barrier and CUDA synchronization and ends after optimizer completion and CUDA synchronization. These fenced steps measure controlled latency. Measure normal unfenced throughput separately.

For dedicated multi-host GPU geometries outside the fixed scale stages, use `stage=GPU_TRIAL` with an independent device monitor. It accepts DDP, FSDP and TP, including three four-GPU hosts. Preserve the existing lease, group and topology validation. A GPU trial gives no scale-stage certification.

Capture one raw JSONL row per rank per launch in the private observer bundle. Use distinct private NCCL log paths per run, host and PID. Keep the original event JSONL, manifests, protocol observations and fixed-revision Query HTTP responses. Have the independent observer seal each JSONL digest before analysis. Use the resulting three pins in launch order.

```sh
python3 benchmark/diagnosis/multihost/training_effect.py baseline.jsonl treatment.jsonl rollback.jsonl \
  --sha256 "$BASELINE_SHA" "$TREATMENT_SHA" "$ROLLBACK_SHA" --output effect.json
```

The metric is the maximum rank duration at each aligned step. Signed savings equal baseline minus treatment. Rollback drift equals rollback minus baseline. The audit rejects missing, duplicated or stale ranks and changes to workload, placement, group, runtime or final loss outside tolerance. It preserves negative savings and never approves a release. One triple yields one descriptive pair. Use independently launched, counterbalanced training and holdout pairs with the existing [intervention review](../intervention_review.py) before claiming a benefit. CPU Gloo checks exercise the DDP code path only.
