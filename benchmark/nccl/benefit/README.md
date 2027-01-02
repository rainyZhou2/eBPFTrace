# Independent replication of a DDP change

This experiment measures the effect of enabling DDP gradient bucket views on the
[existing two-projection training workload](../../diagnosis/multihost/training.py).
Every arm runs real FP32 forward, backward, all-reduce and SGD on seeded random
batches. The result applies to fenced steps of this workload. Model convergence,
unfenced throughput and production request latency require separate experiments.

## Protocol

Use two independently allocated, otherwise idle Linux machines with matching GPU
models, driver, PyTorch, CUDA, NCCL and runtime settings. Expose the same number
of GPUs (2–8) per machine. Each split runs single-host training. Use Python 3.10+
and the same checkout for the planner, both observers and the offline evaluator.
Disable profilers and injection. Keep the private evidence directory outside Git.
Retain the plan, observer JSONL, launch files, rank files, NCCL logs and review with independently
stored SHA-256 pins. Limit write access to the appropriate operator at each stage.
Pins detect drift. An operator controlling both evidence and trusted pins could
replace both. An external scheduler or reviewer must establish allocation identity,
isolation, timing of the seals and custody. Retain failed launches.

1. The planner registers the experiment ID, intervention, implementation digests,
   seed, per-split AB/BA order, world size, warmup, step count and per-step
   noise floor obtained separately on the same machine class. The default
   produces 90 fresh DDP groups per host. Each launch has a 180-second deadline.
2. The training observer on host A seals the full journal. Have the reviewer
   retain its digest before host B begins. Supply only the plan and its pin
   plus the training receipt pin to the holdout observer on host B. The
   training result is the fixed estimate for the repeat. The holdout run IDs
   incorporate that exact training receipt. No tuning or exclusions between splits.
3. Each pair has a new seed. A disables bucket views and B enables them. R
   launches a fresh baseline after both arms. Each arm uses new workers, the same
   data seed within its pair, identical warmup and device fences. The observer
   times rank zero's start handshake through the final group barrier on the host
   monotonic clock. The primary metric includes in-window barriers and IPC.
   Worker timers independently record each synchronized step from after the
   barrier through optimizer completion. The reviewer takes the slowest rank
   per step, then averages within one launch.
4. Audit on the evaluator against the three externally recorded pins. Each split
   must include every preregistered launch, with stable placement, matching
   NCCL communicator and rank identities, finite matching loss, identical initial
   and final parameter hashes across arms and actual parameter updates. Only
   one A minus B difference per pair enters the bootstrap. Negative values
   mean a regression. Both splits need at least 30 pairs, 10 warmup and 32 timed
   steps per launch. Both orders must show positive mean wall savings. The
   95% bootstrap lower bounds of both timing methods must clear the largest of
   the registered noise floor, clock resolution and median absolute rollback
   drift for that method. Each wall rollback must be within 10% of A. The
   training baseline and signed delta must each be within 10% of the holdout.

Keep each run's original `launch.json` and `rank-<i>.json` alongside the NCCL
logs. The evaluator compares their exact bytes with the registered launch,
attempt and pinned observer records. It checks that the slowest interior steps
fit between the last rank finishing the first step and the first rank starting
the final step. This check uses a shared host clock within a launch. The audit
code is part of the plan digest. Use the registered checkout to reproduce an
older result and register a new plan when changing the evaluator.

Each rank log must show one completed communicator initialization and its
matching destruction, with the same process, rank, local device and PCI bus ID.
All ranks must agree on the host and communicator. NVML indices and PCI bus IDs
must each be unique across ranks, and the placement must stay fixed across
launches in a split. An aborted, truncated or ambiguous lifecycle blocks the
result. Auditing older logs with new checks is supplemental evidence only.

Run from the repository root. Set `D` to the local private evidence directory on
each machine. Use empty output paths. Transfer the same sealed plan to both hosts
and the evaluator. Transfer both split directories to the evaluator.

```sh
B=benchmark/nccl/benefit
python3 "$B/contract.py" "$D/plan.json" --world 8 --noise-ns "$NOISE_NS"

# Host A
python3 "$B/observe.py" "$D/plan.json" training "$D/training" --plan-sha256 "$PLAN_SHA256"

# Host B
python3 "$B/observe.py" "$D/plan.json" holdout "$D/holdout" --plan-sha256 "$PLAN_SHA256" \
  --training-sha256 "$TRAINING_SHA256"

# Independent evaluator
python3 "$B/audit.py" "$D/plan.json" "$D/training" "$D/holdout" --plan-sha256 "$PLAN_SHA256" \
  --training-sha256 "$TRAINING_SHA256" --holdout-sha256 "$HOLDOUT_SHA256" --out "$D/review.json"
```

The evaluator exits 0 for a replicated effect, 1 for unmet gates, and 2 for invalid
evidence. Unsupported NCCL initialization log formats fail closed. A successful
measurement command only seals the split. A failed launch cannot be resumed or
dropped from the plan. Register a fresh experiment after diagnosing the failure.
Each change ends with its worker process. No persistent model or system settings
are modified.

The report preserves `release_eligible=false`, `gpu_benefit_ns=null` and an empty
Query validation reference. An independent holdout for this intervention alone
cannot validate any Query prediction or promote an L2 diagnosis. The separate
[intervention reviewer](../../diagnosis/README.md) also requires diagnosis and
snapshot binding, exposure, monitored and unmonitored measurements, blind
predictions, approval and the applicable domain.

Run `python3 -m unittest discover -s benchmark/nccl/benefit -v` for invalid-evidence
regressions and a two-rank CPU exercise when PyTorch Gloo and loopback are available.
CPU evidence always fails the GPU gate.
