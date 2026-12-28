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

## Independent measurement gates

`metrics.json` includes `thresholds` and `stratum_thresholds`. Missing denominators stay `MISSING`. A gate checks the exact one-sided 95% false-confirmation upper bound against 1%, Top-1 and Top-3 against 85% and 95%, impact precision and recall against 90%, unknowns against 15%, safe degradation against 100% and significant prediction P90 error against 10%. These are provisional assessment thresholds. The CPU fixture remains ineligible for release even if its deterministic assertions pass.

The optional diagnosis P95 uses independent 10,000-event windows under a pinned `diagnosis_config` of `{"agents":2,"workers":1,"events":10000}`. Each diagnosis row may include `visibility` containing its revision, a single `clock_domain`, `last_required_received_ns` and `revision_queryable_ns` from an independent observer. Require all windows and at least 200 runs before evaluating the five-second gate. Replay subprocess time remains separate.

### Signed predictions

Before blind evaluation, register a separate `calibrations.jsonl` and pin its SHA-256 in `manifest.inputs.calibrations`. Only the scoring process gets this file. Each row has a `run_id`, `operation_id`, `evaluated_at_ns`, canonical `scenario_key` and `record` containing the persisted [v2 calibration](../../src/query/calibration.cpp). Include `diagnosis_id` on the corresponding diagnosis envelope. Pin the approved artifact with the raw unmonitored, control and scenario times, predeclared warmups and discard reasons. Never populate those measurements from predictions.

The scorer checks the artifact, model and split digests, domain, target, revision, scenario, invalidation, expiry and direction. It rejects reused run IDs, shared calibration and holdout time blocks, reuse of the evaluation run, and splits with fewer than five independent usable pairs. It separately recomputes baseline and delta error limits of 10%, the maximum of timing resolution, twice the clock error and registered noise, and a 2,000-resample paired bootstrap interval. A raw interval crossing zero, a noise-level effect or missing independent input rejects the prediction. The offline bootstrap is independent of the Query service's generator. Validation requires both intervals to exclude zero in the claimed direction.

## Training overhead

The [training controller](../nccl/training.py) creates a separate performance experiment. Recompute it with `python3 benchmark/diagnosis/paired.py DIRECTORY`. Reserve a fresh directory for each backend, strategy, machine type and injection. A run is one launch of all ranks. Steps within the run do not count as independent observations. The baseline and instrumented attempts get distinct IDs but share the model and data seed.

The controller writes the schedule and settings to `manifest.json` before launching workers. `timings.jsonl` contains per-rank monotonic intervals and hardware/software identifiers. `truth.jsonl` carries the requested application delay and measured injection intervals. `events.jsonl` contains the SDK workload events and legacy latency observations. `coverage.jsonl` records delivery counts, failures and skips. The reader checks the plan digest, rank uniqueness, completeness, step and phase order, environment, injection and capture counts. It retains failed or missing attempts in the registered denominator. A modified capture or missing tail prevents an assessment.

`metrics.json` and `report.md` report per-attempt throughput, Step P99 and optional MFU. Paired loss is one minus instrumented throughput divided by baseline throughput. Paired P99 growth is the instrumented P99 divided by the baseline P99 minus one. The provisional overhead gate uses the upper ends of 95% bootstrap intervals over paired means, with limits of 2% throughput loss and 3% P99 growth. At least 30 matched pairs with no missing attempts are required. The result covers the measured SDK and local receiver only. It never certifies an Agent deployment.

## Training, inference and storage faults

`python3 benchmark/diagnosis/fault_matrix.py /tmp/etrace-faults --local --modes off --delay-ms 10` runs isolated CPU controls and application delays. Use a fresh output directory. Local training uses PyTorch forward, backward and checkpoint writes. Inference exercises CPU attention and delays at host boundaries. Storage exercises private temporary files, fsync, a failed read and delayed competing work. The local cases model timing at the selected boundary. Real distributed engines, speculative decoding correctness, EC protocols, production devices and performance acceptance require independent runs.

Use `--isolated-runner /absolute/path` for an approved test executable on dedicated resources. The controller starts one process group per trial with an empty working directory and sends one JSON trial on stdin. The manifest preregisters the seed, workloads, cases, capture modes and repetition order. Mode pairs share a workload seed. Default families are training, inference and storage. Default modes are off, host, baseline, targeted and framework. Unconfigured cases stay SKIPPED and exit 77. A timeout, nonzero exit, missing injection or inconsistent restoration fails the trial. No report grants release.

The runner must provide a single JSON result up to 1 MiB on stdout or exit 77 when prerequisites are absent. Echo the trial identity, family, case and mode. Record monotonic `start_ns`, `completion_ns` and `restored_ns`, a nonempty `observations` object with independent reference timings, matching nonempty configuration objects `before` and `after`, and boolean `restored`. Include `injected` entries with stage, begin_ns and end_ns. Controls have no delays. Multi and tied cases have two. A timed-out runner cannot prove recovery. External resource changes require independent automatic expiry enforced by the isolated test system. Keep secrets, raw object names and model inputs out of all result records.

The paired Gloo or NCCL harness accepts `--microbatches N` for 1–64 equal chunks of each fixed token batch. It accumulates scaled gradients before one optimizer step and records rank-specific operation IDs. Explicit gradient completion is a zero-duration host marker. Capture verification checks every contributing backward operation. The default remains a single batch.
