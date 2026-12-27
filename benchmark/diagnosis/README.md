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
