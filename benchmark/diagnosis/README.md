# Blind CPU replay

Use a Linux build containing `etrace causality-replay --json` and Python 3.9 or newer. The controller creates a fresh private directory and never edits a running workload.

```sh
python3 benchmark/diagnosis/run.py /tmp/etrace-blind --solver /build/etrace --seed 71
python3 benchmark/diagnosis/score.py /tmp/etrace-blind
ETRACE_REPLAY_BIN=/build/etrace python3 -m unittest discover -s test/sdk -p test_diagnosis.py
```

The matrix covers scheduler delay, unrelated activity, thread and lock reuse, successful handoff, missing release, local quota overlap, unrelated CPU pressure, parallel work, tied roots, missing service and healthy controls. The inputs are synthetic protocol fixtures. The solver receives one WindowInput JSON value per process. Each report comes from the compiled solver. Quota overlap is scored as an observation. The runner never turns it into a proven cause.

For an isolated blind run, generate inputs with `run.py DIRECTORY --phase prepare`. Give a separate worker only `events.jsonl` in its own directory. Invoke `run.py WORKER_DIRECTORY --phase replay --solver /build/etrace`. Copy `execution.json`, `diagnoses.jsonl` and `simulations.jsonl` into the controller directory for `score.py DIRECTORY`. The single-machine shortcut uses an empty working directory and a reduced environment. Use separate accounts or machines to enforce file isolation.

The manifest pins input hashes, matching fields, time tolerance, waiting threshold, exclusions and seed. Each independently labeled run contains one operation. Duplicate IDs or unregistered records stop scoring. Missing outputs, elapsed-time mismatches, failed restoration, transport mismatches and solver failures remain in the denominator. An empty denominator produces JSON null. Top-k uses Wilson intervals. The negative-control upper limit uses an exact one-sided binomial interval. Synthetic cases supply regression checks only. They cannot establish an independent operational error rate.

The report separates labels, ranked root paths, multi-root sets, affected ranks, signed predictions and replay wall time. The CPU matrix leaves `affected_ranks` and `measured_delta_ns` null and records simulations as `not_requested`. For independent experiments, include labeled rank sets and measured deltas with preregistered noise bounds, plus the corresponding revision-pinned diagnosis and validated simulation responses. Keep all raw records within the authorized environment. Hardware runs, intervention accuracy, plan expiry, process recovery, tenant isolation and operational latency require separate measurements. This scorer never grants production release.

## Comparing builds with report v2

Use fresh directories and the same registered inputs for both binaries. This local regression check runs the full solver twice on the candidate to check in-memory partitioning. Use the separate-worker procedure above for blind experiments.

```sh
python3 benchmark/diagnosis/run.py /tmp/ref --phase prepare --seed 71
cp -R /tmp/ref /tmp/candidate
python3 benchmark/diagnosis/run.py /tmp/ref --phase replay --solver /path/to/old/etrace
python3 benchmark/diagnosis/run.py /tmp/candidate --phase replay --solver /path/to/new/etrace --partition-shards 8
python3 benchmark/diagnosis/report_v2.py /tmp/candidate --baseline /tmp/ref
```

Keep the manifest, inputs, execution metadata, output JSONL and report together. The report groups results by family and transport. A completed run can still fail a correctness check. Missing and skipped records remain registered. Only evaluated negative controls count toward the false-confirmation bound. With zero errors, at least 299 independent controls are needed for a one-sided 95% upper bound of at most 1%. Job-level precision and recall are averaged over jobs with defined denominators.

To include training overhead, preregister `paired_plan_digest` in both manifests using `score.canonical_digest` of the training plan. Pass the measurement directory with `--paired`. V2 requires 30 complete pairs and upper 95% limits of 1% throughput loss and 3% Step P99 growth. The earlier paired report keeps its original limits.

Exit codes are 0 for PASS, 1 for FAIL, 2 for invalid input and 77 for MISSING. A changed diagnosis fails comparison. Identical solver hashes or incomplete comparisons cannot establish equivalence across builds. CPU fixtures lack hardware evidence and should return 77 when all regression checks pass. The report always sets `release_eligible` to false.

## Independent measurement gates

`metrics.json` includes `thresholds` and `stratum_thresholds`. Missing denominators stay `MISSING`. A gate checks the exact one-sided 95% false-confirmation upper bound against 1%, Top-1 and Top-3 against 85% and 95%, impact precision and recall against 90%, unknowns against 15%, safe degradation against 100% and significant prediction P90 error against 10%. These are provisional assessment thresholds. The CPU fixture remains ineligible for release even if its deterministic assertions pass.

The optional diagnosis P95 uses independent 10,000-event windows under a pinned `diagnosis_config` of `{"agents":2,"workers":1,"events":10000}`. Each diagnosis row may include `visibility` containing its revision, a single `clock_domain`, `last_required_received_ns` and `revision_queryable_ns` from an independent observer. Require all windows and at least 200 runs before evaluating the five-second gate. Replay subprocess time remains separate.

### Signed predictions

Before blind evaluation, register a separate `calibrations.jsonl` and pin its SHA-256 in `manifest.inputs.calibrations`. Only the scoring process gets this file. Each row has a `run_id`, `operation_id`, `evaluated_at_ns`, canonical `scenario_key` and `record` containing the persisted [v2 calibration](../../src/query/calibration.cpp). Include `diagnosis_id` on the corresponding diagnosis envelope. Pin the approved artifact with the raw unmonitored, control and scenario times, predeclared warmups and discard reasons. Never populate those measurements from predictions.

The scorer checks the artifact, model and split digests, domain, target, revision, scenario, invalidation, expiry and direction. It rejects reused run IDs, shared calibration and holdout time blocks, reuse of the evaluation run, and splits with fewer than five independent usable pairs. It separately recomputes baseline and delta error limits of 10%, the maximum of timing resolution, twice the clock error and registered noise, and a 2,000-resample paired bootstrap interval. A raw interval crossing zero, a noise-level effect or missing independent input rejects the prediction. The offline bootstrap is independent of the Query service's generator. Validation requires both intervals to exclude zero in the claimed direction.

### Preregistered intervention reviews

Use the [intervention reviewer](intervention_review.py) on the independent evaluator. Before measurement, seal an `etrace.intervention-plan/v1` JSON object with `seed`, `minimum_release_pairs`, `max_relative_error_ppm` up to 100000, `allowed_exclusions`, `scope_digest` and three ordered arrays named `development`, `training` and `holdout`. Compute `scope_digest(record)` from the planned v2 calibration using the reviewer. It binds diagnosis, revision, interventions, domain, model, experiment, rule, timing uncertainty, snapshot and expanded targets while omitting measurements and approval fields. Retain the SHA-256 of the exact plan bytes outside the run directory. Set `validation.plan_digest` to that value.

Each plan row identifies a complete launch by `run_id`, `job_id`, `time_block`, `machine_id`, `incident_family` and `parent_incident`. Use `launch(run)` to include warmup status and exposure units in training and holdout rows. Keep all five grouping dimensions disjoint across splits. Use fresh jobs distinct from the evaluated job. Schedule control A and intervention B with `assignment(seed + 1, len(training))` and `assignment(seed + 2, len(holdout))` before execution. Record each run's `launch` object with machine, family, parent, `pair_order` (AB or BA) and boolean `rollback_verified`. Stop the experiment if restoration fails and retain the failed record. Count only independent usable target launches. Plan at least 30 per split and allow extra launches for exclusions.

Before revealing measurements, seal `etrace.blind-predictions/v1` with the same `plan_digest`, `predicted_baseline_ns`, `signed_delta_ns` and `rows` of `run_id` and `signed_delta_ns` for holdout launches. Preserve refusals with a null delta. The evaluator supplies both pins from trusted storage. Use a fresh output path.

```sh
python3 benchmark/diagnosis/intervention_review.py \
  --plan plan.json --plan-sha256 "$PLAN_SHA256" \
  --predictions blind.json --predictions-sha256 "$BLIND_SHA256" \
  --calibration calibration.json --out review.json
```

The immutable report retains both signs of measured effects, the paired interval, monitoring costs, exclusions, missing predictions, overestimates and underestimates. A review never enables publication. After independent approval, a trusted Query administrator may pin the exact canonical v2 `calibration_digest` in `simulation.active_digests`, enable `persist_calibrations` and `simulation.publish_predictions`, set `simulation.minimum_release_pairs` to the registered threshold (5–128) and configure the matching domain and error limit. The calibration must fit 64 KiB. Query repeats its scope, holdout, expiry and revocation checks. Remove the pin or disable publication to withdraw predictions while keeping the audit history. A zero threshold retains legacy behavior for records without release metadata and rejects preregistered records.

## Training overhead

The [training controller](../nccl/training.py) creates a separate performance experiment. Recompute it with `python3 benchmark/diagnosis/paired.py DIRECTORY`. Reserve a fresh directory for each backend, strategy, machine type and injection. A run is one launch of all ranks. Steps within the run do not count as independent observations. The baseline and instrumented attempts get distinct IDs but share the model and data seed.

The controller writes the schedule and settings to `manifest.json` before launching workers. `timings.jsonl` contains per-rank monotonic intervals and hardware/software identifiers. `truth.jsonl` carries the requested application delay and measured injection intervals. `events.jsonl` contains the SDK workload events and legacy latency observations. `coverage.jsonl` records delivery counts, failures and skips. The reader checks the plan digest, rank uniqueness, completeness, step and phase order, environment, injection and capture counts. It retains failed or missing attempts in the registered denominator. A modified capture or missing tail prevents an assessment.

`metrics.json` and `report.md` report per-attempt throughput, Step P99 and optional MFU. Paired loss is one minus instrumented throughput divided by baseline throughput. Paired P99 growth is the instrumented P99 divided by the baseline P99 minus one. The provisional overhead gate uses the upper ends of 95% bootstrap intervals over paired means, with limits of 2% throughput loss and 3% P99 growth. At least 30 matched pairs with no missing attempts are required. The result covers the measured SDK and local receiver only. It never certifies an Agent deployment.

## Training, inference and storage faults

`python3 benchmark/diagnosis/fault_matrix.py /tmp/etrace-faults --local --modes off --delay-ms 10` runs isolated CPU controls and application delays. Use a fresh output directory. Local training uses PyTorch forward, backward and checkpoint writes. Inference exercises CPU attention and delays at host boundaries. Storage exercises private temporary files, fsync, a failed read and delayed competing work. The local cases model timing at the selected boundary. Real distributed engines, speculative decoding correctness, EC protocols, production devices and performance acceptance require independent runs.

Use `--isolated-runner /absolute/path` for an approved test executable on dedicated resources. The controller starts one process group per trial with an empty working directory and sends one JSON trial on stdin. The manifest preregisters the seed, workloads, cases, capture modes and repetition order. Mode pairs share a workload seed. Default families are training, inference and storage. Default modes are off, host, baseline, targeted and framework. Unconfigured cases stay SKIPPED and exit 77. A timeout, nonzero exit, missing injection or inconsistent restoration fails the trial. No report grants release.

The runner must provide a single JSON result up to 1 MiB on stdout or exit 77 when prerequisites are absent. Echo the trial identity, family, case and mode. Record monotonic `start_ns`, `completion_ns` and `restored_ns`, a nonempty `observations` object with independent reference timings, matching nonempty configuration objects `before` and `after`, and boolean `restored`. Include `injected` entries with stage, begin_ns and end_ns. Controls have no delays. Multi and tied cases have two. A timed-out runner cannot prove recovery. External resource changes require independent automatic expiry enforced by the isolated test system. Keep secrets, raw object names and model inputs out of all result records.

The paired Gloo or NCCL harness accepts `--microbatches N` for 1–64 equal chunks of each fixed token batch. It accumulates scaled gradients before one optimizer step and records rank-specific operation IDs. Explicit gradient completion is a zero-duration host marker. Capture verification checks every contributing backward operation. The default remains a single batch.

## Bounded dual-version replay

Publish complete WindowInput files by atomic rename into a private inbox. Use the same retained binary paths throughout one observation period.

```sh
python3 benchmark/diagnosis/shadow.py --baseline /opt/old/etrace --candidate /opt/new/etrace \
  --watch /tmp/snapshots --output /tmp/shadow-run --json --limit 100 --seconds 600 --timeout 30
```

Use `--input WINDOW` without `--output` for a single comparison. The directory reader accepts .json with `--json` and .pb otherwise. Both processes receive the same in-memory bytes, including cutoff, revision and policy. For JSON input the comparator also checks explicit cutoff, tenant, job and revision against supplied report fields. For a binary snapshot with no echoed cutoff the recorded cutoff is null. The SHA-256 still identifies the exact bytes.

Each side writes under its own `baseline/` or `candidate/` namespace. Read only pairs with a completed `diff/` entry and a successful journal record. The audit groups parallel evidence by directed endpoints and relation. It reports additions, upgrades, removals including downgrades, and changed evidence on retained semantic dependencies. Consult the rule, reason, event references and linked aggregate membership. Treat truncated reports as partial observations. Neither side supplies ground truth. Limits include 10,000 directory entries, 32 MiB input, 64 MiB per solver response and 1 GiB per archive. Exit status is 0 for equivalent results, 1 for changes and 2 for failed or empty comparisons.

## T0 through T5

```sh
python3 benchmark/diagnosis/fault_matrix.py /tmp/local-sweep --local --tiers T0 T1 T2 T3 T4 T5 --modes off
python3 benchmark/diagnosis/fault_matrix.py /tmp/dedicated --builtin --observer /opt/lab/reference-reader \
  --fixture /run/user/1000/private-lab/experiment.sock --repetitions 5 --timeout 120
```

One repetition schedules 83 cases per selected capture mode, each with one warmup and one measurement. Pair by profile, case and repetition. Seeds match across modes. Attempts receive fresh nonces. The full matrix exercises 2/4/8 GPU configurations, RDMA and Socket, DDP and FSDP, TP overlap, SGLang and vLLM, 3FS and object storage. `--local` exercises CPU timing boundaries using private threads, socket pairs, tensors and files. It always reports LOCAL_ONLY. Profile labels on those rows describe intended workloads. Use them for regression only.

Use `--builtin` only in an isolated allocation. Native T0, T2 and T3 launches require PyTorch with NCCL and explicit CUDA_VISIBLE_DEVICES. The launcher sets ETRACE_TRIAL_ID, ETRACE_TRIAL_ATTEMPT and ETRACE_TRIAL_MODE for a preinstalled capture system. Site instrumentation must implement the requested capture mode. Quota changes are confined to a fresh, disposable cgroup under a delegated test allocation. The runner never changes parent quotas, drivers or production paths.

T1, T4, T5 and the T2 quota and reclaim cases support a [dedicated allocation](allocations.md) or a dedicated test fixture. For the fixture path, use `--fixture`. Supply an owned Unix stream socket and parent directory with no group or other access. The [driver](isolated.py) sends one newline-delimited JSON request. Version 1 includes the trial, replay_digest and fixed transfer, token, storage quorum or private cgroup dimensions. The site owns isolated peers, engines, disposable targets, capture configuration, automatic expiry and restoration. Return a single newline-delimited result as above with matching id, attempt and profile, plus observations.operation_id and observations.replay_digest. Before any changes, an unavailable site can return matching identifiers, status UNAVAILABLE and started false. Missing resources produce a skip. An approved standalone tier runner may replace the built-in driver using `--isolated-runner` and the same trial and result fields.

The controller invokes the separate observer executable with only id and attempt on stdin. Its stdout JSON must match the [independent reference contract](fault_reference.py). Bind id, attempt, profile, mode and operation_id, plus replay_digest whenever the workload includes one. Record recovered, clock_error_ns, capture_count, observed_stages (stage, begin_ns, end_ns), and confirmed_stages from the separate diagnosis. Use a common normalized time domain. Include two groups and per-rank timeline for T0, two distinct hosts, selected transport, send, delivery, consumption and any local CQE for T1, rank steps, training and membership metadata for T2/T3, matched requests and engine events for T4, or target logs, commit, quorum and consumption for T5. Collect at the actual instrumented boundaries and retain source logs independently. Restrict observers to authorized logs under separate credentials. A separate executable alone cannot prove independence.

Results retain contradictory observations. A mismatch or failed recovery blocks subsequent external injections. Missing prerequisites stay in the registered denominator. Exit 77 indicates unexecuted cases and exit 1 indicates failures. REFERENCE_MATCH records agreement on an individual trial. Use independent repeated measurements for performance gates. No invocation marks a deployment eligible for release.

### Independent reference reader

Set `ETRACE_REFERENCE_ROOT` to an absolute, private directory and pass `--observer "$PWD/benchmark/diagnosis/reference_reader.py"` to the matrix. The reference directory must be owned by the observer or root with no group or other access. Publish files atomically with mode 0600 before reporting restoration. Keep the experiment process outside the observer's write domain. A distinct source string does not authenticate a producer.

Three independent feeds write `<id>.<attempt>.<role>.json` for roles `monitor`, `workload` and `diagnosis`. Each file is limited to 1 MiB and 4096 ordered records. Include `version=1`, `role`, distinct `source`, `complete=true`, `dropped=0`, `clock_error_ns`, `last_seq` and `records` with contiguous `sequence` starting at 1. All feeds bind the same `id`, `attempt`, `family`, `profile`, `mode` and `operation_id`. Include the same `replay_digest` in all three files when replay is enabled.

* The monitor emits `before` and `after` records with numeric `captured` totals and the settings actually read at each boundary. Record each observed stage with `begin` and `end` events. Supply the stage name and `at_ns` on interval boundaries and the observation time on the final record.
* The workload feed supplies the tier's measured records. T1 uses `send`, `delivered`, `consumed` and, for RDMA, `local_cqe` with `node` and `at_ns`. Other tiers start with `metadata` followed by per-rank, per-request or per-target records. The [reader tests](../../test/sdk/test_reference_reader.py) show all six formats.
* The diagnosis feed records the independently obtained `claim` rows with `stage` and `level`. Only L2 and L3 count toward confirmed stages. A sealed empty set is required when no causes were confirmed.

The reader calculates deltas, checks transport endpoints and pairs observed intervals. The controller compares these measurements to its preregistered trial and injection receipt. The reader cannot provision isolated hardware, collect engine telemetry or authorize a release.

### Live shadow comparison

Set the graph worker `shadow_inbox` to a dedicated absolute local path owned by the worker with mode 0700. Replicas can share a tenant volume when the filesystem supports atomic rename, directory fsync and advisory file locks across hosts. Run readers with the same UID and the same archive path. Limit access to the worker tenant. Use encrypted storage with the same retention controls as the input snapshot. Only confirmed publications enter the inbox. Each file is named by the SHA-256 of its replay bytes including revision. The worker admits one queued snapshot up to 32 MiB, up to 128 files and 512 MiB on disk. Monitor `etrace_shadow_dropped_total` and `etrace_shadow_written_total`. Dropped snapshots reduce shadow coverage.

Impact snapshots use the suffix `.impact.pb` and include the sealed window and its resource filter. The watcher passes `--impact` to both replay binaries. An unsupported binary or mismatched filter leaves the snapshot in the inbox for retry.

Run a bounded watch with separate solver executables and a new archive directory per run.

```sh
python3 benchmark/diagnosis/shadow.py --watch /var/lib/etrace/inbox --consume \
  --baseline /opt/release/etrace --candidate /opt/candidate/etrace \
  --output /var/lib/etrace/archive/run-001 --seconds 600 --limit 100
```

Add `--resume` to reopen an archive for the same executable hashes and encoding. Use `--serve --consume --attempts 3` for repeated bounded batches. The active reader holds an advisory lock on the inbox and another on the archive. A standby retries acquisition with jitter. Attempts share a batch deadline. After three failed batches the service pauses that input in place and counts it under `paused` across restarts. Repair the cause, stop the service and run a bounded `--resume` pass to retry paused files. Rotate archives at 1 GiB of reports or 64 MiB of journal data. Keep immutable executables for the whole run. Switch to a new archive when either binary changes.

A successful comparison syncs both results, the difference and journal before removing its input. Errors leave inputs available for the next run. Deduplicate across runs by snapshot digest. A crash before admission may leave no sample. Disable the setting and restart workers to stop publication. Drain and expire local archives separately.
