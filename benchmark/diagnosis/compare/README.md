# Blind tool comparison

These scripts orchestrate and evaluate **site-installed, hash-pinned adapters**. They ship no third-party profilers or guessed native format parsers. The site adapter must provide the documented normalized event projection and retain the original output. A missing tool remains MISSING. The original paired, shadow and CPU reports keep their own rules and exit codes.

```sh
python3 benchmark/diagnosis/compare/plan.py study.json tools.json /lab/study
python3 benchmark/diagnosis/compare/runner.py tools.json /allocation/job.json /lab/study/ATTEMPT.json --adapter /opt/lab/tool-adapter
python3 benchmark/diagnosis/compare/report.py /lab/study /audit/seal.json /audit/reference.jsonl /audit/comparison
```

The study uses `etrace.comparison/v1`, `status=PLANNED`, `release_eligible=false`, `unit=job_launch`, `instrumentation=separate_launches`, `truth_visibility=scorer_only`, distinct `variants`, `faults`, an integer `seed` and `paired_runs_per_stratum`. The optional `ablation` field requests the A1–A5 variants in `catalog.py`. Include prespecified tasks, tolerances, topology, order blocks and decision criteria in the private registration. Give the scheduler only the required execution details and the measured process only one row from `requests.jsonl`. Apply authorized perturbations through a separate workload owner.

The `etrace.tools/v1` catalog's `tools` object covers `etrace_pinned`, `etrace_candidate`, `no_capture`, `offwaketime`, `perfetto`, `nsys`, `torch_flight_recorder`, `hta` and `dpro`. Each registered tool declares `support` as SUPPORTED, METHOD_ONLY or NOT_APPLICABLE. A method reproduction stays separate. Inapplicability requires a reason. Otherwise provide `version`, `build_source`, `image_digest`, `adapter_digest`, `config_digest`, `dependencies`, `features`, `recommended`, `same_budget`, `max_bytes` and `timeout_s`. Maintain different catalogs for different acquisition conditions.

A private allocation supplies `isolated=true`, `automatic_expiry=true`, `expires_ns`, its single `request` and a `window` with `begin_ns`, `end_ns`, `tolerance_ns`. The locked executable receives a fixed operation argument and label-free JSON request. It returns one bounded JSON response per operation. Inspect `adapters/isolated.py` for all required receipts. Stop runs even when start fails. Use an external supervisor for independent rollback. Only compare explicit common semantics. Preserve unsupported fields as null with absence reasons. Do not fabricate event IDs or causal edges from aggregate counts.

After all launches have ended, freeze the registration checksum and the complete `results` map in the independent seal. Keys are attempt IDs and values are file hashes or null for missing data. Add `reference` with the independent truth file's checksum. Reference records contain `source=independent_observer`, matching attempt and trial IDs, fixed window and reference events. The scorer validates the sealed outputs before loading truth. It maximizes one-to-one match count before minimizing absolute endpoint error within each operation bucket. The input budget is 96 events per bucket. Aggregate-only tasks need separate registered metrics.

Reports preserve denominators, unmatched events, ambiguity, interval union overlap, per-attempt F1 and paired bootstrap intervals. Keep a single hardware and workload stratum per report. Comparisons without compatible inputs, adequate repetitions and independent approvals cannot establish a ranking or release claim.
