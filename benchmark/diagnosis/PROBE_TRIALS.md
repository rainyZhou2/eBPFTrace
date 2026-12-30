# Probe ranking and outcome audit

The analysis projection exposes `probe_shadow` when the solver identifies evidence gaps. Its decisions are advisory. Only a verified input window matching the diagnosis revision and target can supply inventory. The report retains the archive's unverified provenance. A sealed catalog does not authorize execution. The shipping planner and feedback remain separate.

For comparable, versioned estimates with at least 30 attempts the shadow ranker uses a one-sided Wilson lower bound. A single estimate uses z = 1.645. Simultaneous estimates share an error budget of 0.05 by Bonferroni correction. Alternative observations of the same gap take the largest lower bound. Joint requirements use the union bound on failure. Missing samples remain cold. The v1 profile has no joint-trial, sampling or incident log, so this ranking cannot establish a calibrated production success rate.

The ranker searches up to 32 source closures and 496 pairs per round. It charges shared prerequisites once, uses the largest fraction of remaining headroom across cost dimensions and recomputes after selection. The comparison uses the baseline limits of eight additional sources, 1,000 additional events per second and a 30-second inventory lifetime at the window cutoff. A missing cost dimension, absent authority, incompatible policy or stale identity prevents selection. A cancelled search returns no partial recommendation.

## Audit executed assignments

Use a private export of authenticated collector records and independent observer results. Keep the original grant, readback and proof records for review. The export step belongs to the authorized deployment. This reducer has no access to a live control plane.

```sh
python3 benchmark/diagnosis/probe_trials.py /audit/export /audit/seal.json /audit/reports/run1
python3 -m unittest discover -s benchmark/diagnosis -p test_probe_trials.py
```

The external seal has `schema=etrace.probe_trials/v1` and two SHA-256 digests named `allocations` and `outcomes`. Each covers the exact bytes of the corresponding JSONL file. The reducer bounds each file to 32 MiB, 50,000 rows and 8 KiB per record. Export integers as JSON numbers and unknown measurements as null. Retain only the approved projection. Never include credentials or original payloads.

* Both files use `tenant`, `job_id`, `host`, `diagnosis_id`, `revision`, `plan_id`, `source`, `version` and `gap` as the trial identity. Diagnosis and plan IDs are 64-character lower-case hex. Real grants and outcomes bind `fence` to `policy_epoch = 2 * fence`.
* `allocations.jsonl` projects one authorized decision per source and gap. Set `kind` to `assignment` or `declined`. Include `authorized=true`, `reason`, `assigned_ns`, `estimated_cost`, `incident_id`, `kernel`, `workload_shape`, `sampling` and the profile digest `profile`. Keep trigger IDs distinct from stable incident IDs. Rows marked `kind=shadow` are excluded entirely.
* `outcomes.jsonl` includes the terminal plan `state`, `delivery_revision`, `pending`, `activation_readback`, `incremental_cost`, `reproduced`, `independent_evidence`, `closed`, `before_width_ns`, `after_width_ns`, and `baseline_restored_ns` per source and gap. The `observation_digest` identifies independent adjudication. Only a completed capture with activation readback, reproduction and new independent evidence can count as closed. Keep missing outcomes absent. Supply verified cost dimensions using the field names in `ProbeCost`. Retain the original revision 1 if a final delivery correction at revision 2 settles pending events. Legacy revision 0 has no correction.
* `attempts.jsonl` preserves declines, estimates, outcomes, narrowing and time from assignment to baseline recovery. The report counts every allocation including failures, missing receipts and withdrawals. A second count keeps the first assignment per incident within each comparable cohort, with the trial identity breaking timestamp ties. Only adjudicated reproductions from those unique incidents enter the conditional closure counts. Non-reproduction is a distinct category. A sample below 30 remains cold.

Write each new export to a fresh output directory. Duplicate identical records collapse. Contradictory assignments, foreign receipts, changed seals and corrections that change adjudication fail the run. A later sealed export can incorporate delayed outcomes without modifying previous reports. Evaluation never updates a live profile or authorizes rollout.
