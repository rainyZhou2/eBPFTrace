# Independent scale acceptance

The planning, replay and audit commands are offline. They never install privileges, issue grants, enable routes or inject faults. The checked-in [reference plan](scale-v1.json) uses the `etrace.scale/v1` schema. Python 3.9+ reads JSON directly. A preinstalled PyYAML also permits YAML with duplicate keys and aliases rejected.

```sh
python3 benchmark/fleet/scale_plan.py benchmark/fleet/scale-v1.json
python3 benchmark/fleet/scale_vectors.py benchmark/fleet/scale-v1.json
python3 -B -m unittest discover -s benchmark/fleet
python3 benchmark/fleet/window_profile.py benchmark/fleet/window-reference-20261229.jsonl
```

The final command retains its original nonzero status when the paced 1.4 s optimization target is missed. The reference CPU vector tests 10,000 requests twice, including the rack, small-job and single-tenant controls. It also compares 500 exact 1,024-member ALL reductions to a full sort and exercises missing or duplicated leaves. The two historical files each contain 200 windows. The paced run has 200 PARTIAL states and four arrivals over five seconds. The burst record lacks the state field. These results cannot validate hardware performance.

## Budget

All grant limits are concurrent. The optional `fleet.site_grants` array follows sorted cluster UID order. Shares are static and cannot exceed either the cluster allowance or the parent total. A shortfall appears in `deficit_grants` and prevents binding. The 20-second enhancement cutoff and 30-second workload renewal are independent. Planning computes logical local writes, reserved space, node renewal rate and the upper bound for continuous summary and enhancement traffic. Supply `receiver` with integer `control_Bps`, `replay_Bps`, `overhead_percent`, `sustainable_Bps`, `utilization_percent`, `lost_replicas` for the bandwidth-only replica estimate. Storage, connection and event-rate capacity must be confirmed separately.

For a pure request replay, use `storm_driver.py PLAN INVENTORY.jsonl REQUESTS.jsonl`. Each inventory row carries node and cluster UIDs, rack, optional overlapping `domains` and its authorized `jobs`. A job contains `tenant`, `job_id`, `job_attempt`. Each request adds `node_uid`, `request_id` and optional `age`. Optional `fleet.weights` maps each tenant to a 1–64 quantum. The replay is a single bounded round. The separate grant audit uses the actual activation and withdrawal intervals to detect overcommitment, old owners, unconfirmed probe actions or TTL extension. Replay never counts as physical probe observation.

## Independent observation contract

Only after authorization, create a fresh plan with `mode=audit` and identifiers for the site `authority`, independent `observer` and tested `rollback` procedure. Keep operational credentials and recorders outside the audit. Supply a scheduler-owned private allocation JSON (mode 0600) in the same isolated domain as the controller.

```sh
python3 benchmark/fleet/inventory_check.py approved.json allocation.json /allocation/attempt-001
python3 benchmark/fleet/scale_report.py approved.json /allocation/attempt-001 --observer /observer/seal.json
```

The allocation carries `run_id`, `attempt_id`, `allocation_id`, the three plan identifiers, `dedicated=true`, `start_ns`, `expiry_ns`, `version`, `workload`, `binary_digest`, `config_digest`, `plan_digest`, `inventory_digest`, `hosts`, `scope` (fleet, job, combined), `mode` (local, summary, remote), and `strata` keyed by preregistered measurement stratum. Each stratum names the workload (service, training, inference) and capture stage (steady, enhanced). For job and combined trials include `job_digest` of the exact `inventory.json` bytes. Plan and inventory hashes are SHA-256 over canonical sorted compact JSON plus LF per document or row. Use `assurance.encoded`. A hash identifies content. The trusted transport and separate write domains authenticate the scheduler and observer.

Each host has the run and attempt IDs, `cluster_uid`, `node_uid`, `boot_id`, `physical_host`, `virtualization` (physical or vm), `node_generation`, `rack`, `rack_generation`, `kernel`, `cpu_model`, `cgroup_millicores`, `storage`, `agent_version`, `btf_digest`, `probe_digest`, and authorized jobs. Binding creates a new directory and immutable manifest plus `node_inventory.jsonl`. Host, boot and physical backing identities are checked independently.

Write the other JSONL files atomically. Include the same `run_id` and `attempt_id` in every row.

| File | Observation |
|---|---|
| `installed_limits.jsonl` | One row per node with `node_uid`, `config_digest`, `cpu_millicores`, `rss_bytes`, `map_bytes` |
| `node_costs.jsonl` | Node, elapsed ns, hourly sample count, agent, analysis, SDK and BPF CPU ns, RSS and Map peaks, disk and network bytes, FD and thread peaks. See `measurements.costs` for all required counters and stop conditions |
| `grants.jsonl` | Each activation with node and job identity, `allocation_epoch`, `grant_id`, `binding_generation`, `fence`, `issued_ns`, `active_ns`, `not_after_ns`, `withdrawn_ns`, `authorized`, `probe_readback`, `baseline_restored` |
| `coverage.jsonl` | Per node booleans `deployed`, `alive`, `queryable`, `independent_health` and sorted disjoint half-open `effective_minutes` measured from start. A common full minute is required |
| `pairs.jsonl` | Independent baseline and candidate IDs, workload hashes, `pair_id`, `stratum`, `samples`, `status=COMPLETE`, optional `enhanced_seconds`. `baseline` and `candidate` carry throughput and workload-specific P99 ns. The mean paired change uses 2,000 bootstrap draws |
| `windows.jsonl` | Independent window timeline with `kind`, `window_id`, `launch_id`, `observer_verified`, `clock_domain`, shape, completion status and correct-result check. The six normalized ns timestamps and workload bounds are in `measurements.latency`. Include every timed-out or incomplete attempt |
| `failover.jsonl` | One independent record per scenario from `scale_report.requirements`, including `case`, `status`, `restored`, `evidence_digest` and scenario counters from `scale_report.recovery` |

Job and combined runs additionally require [membership, cutoff and receipt evidence](../diagnosis/multihost/README.md). The observer seal contains both IDs, `observer`, `manifest_digest`, `environment=dedicated_hardware`, `closed_ns`, a `files` map of artifact names to exact SHA-256 and counters `wrong_confirmations`, `unmarked_loss`, `expired_probes`, `cross_tenant`, `conflicting_roots`, `unauthorized_bindings`. Supply only data obtained from the independently authorized monitor. Missing evidence remains MISSING. Malformed or foreign evidence is invalid.

`rollout_verdict.json` covers exactly one attempt, one scale and one mode. Exit 0 indicates a completed measurement, 1 a failed gate, 2 malformed input and 77 missing evidence. `release_eligible` stays false. Verify every lower tier, hardware pool, peak period, independent control, fault environment and rollback before approving an expansion. Concurrent F4 and G5 require a separate combined result. Local success gives no evidence for remote ingestion.

## Fault observations and scoped sign-off

Use a new audit plan and attempt for each environment, workload, scale and deployment mode. The collectors are offline readers. Run disruptive exercises only in a separately approved isolated pool. Keep the independent observer, scheduler and approval register in separate write domains. Obtain the two SHA-256 pins below through trusted channels. An unsigned file beside the attempt cannot authenticate itself.

Before binding, add `production_review` to the audit plan with these entries. Use `assurance.digest(assurance.encoded(value))` for canonical JSON digests and SHA-256 of the exact bytes for files.

* `environment` contains the full Git `commit`, `profile`, `architecture`, `kernel`, `device`, `driver`, `cuda`, `nccl`, `framework`, `network` and `environment` (dedicated_hardware or production_pilot). Use explicit identifiers for inapplicable technologies. For multiple kernels use the digest of the sorted distinct kernel IDs.
* `launches_digest` pins the sorted list of independent blind diagnosis launch IDs. Retain timeouts and failures. Use at least 299 independent negative controls.
* `component_cases` maps required components to digests of their sorted case IDs. Include cli, agent, recorder, archive, solver, compatibility and packaging. Add sdk after P0 and collector, worker, query, operator and storage for nonlocal modes. Register further required suites under distinct component IDs. Keep the S, K, hardware, ablation and comparison case IDs traceable to their original reports.

After [binding the inventory](#independent-observation-contract), list the exercises and collect the observer's immutable JSONL.

```sh
python3 benchmark/fleet/fault_exercise.py approved.json "$ATTEMPT" --list-cases
python3 benchmark/fleet/fault_exercise.py approved.json "$ATTEMPT" \
  --observations "$MONITOR/observations.jsonl" --observations-sha256 "$OBSERVATIONS_SHA256"
```

Supply one row per case with `manifest_digest`, run and attempt IDs, `case`, `observer`, distinct `injector` and `status`. Use FAILED, MISSING or UNSUPPORTED with a reason when incomplete. OBSERVED requires `environment=dedicated_hardware`, `independent_readback=true`, one observer clock domain, ordered fault, service recovery and final verification timestamps in ns, configuration hashes before and after restoration, expected and observed outcome digests and safety counters. See [measure](fault_exercise.py) and the [executable contract](test_production_review.py) for each record shape.

* Loss checks use one source generation starting at sequence one. Preserve its generated, WAL-synced, read-back replica and recovered contiguous frontiers, prefix hashes and reported gap. Disk loss uses only independently copied data for the durability guarantee. Unsynced and unreplicated suffixes are reported separately.
* Disconnect requires 120 seconds of outage. New events must become visible within 30 seconds of recovery and the queue must drain within 300 seconds. Publication must resume within 60 seconds of lease acquisition. Each takeover checks stale writes, root uniqueness and revision monotonicity. Include API outage, lagging replica, routing rollback and site isolation for nonlocal modes.
* Rollback needs an issued and removed timestamp per inventoried node, no leaked resources, the old binary and query path, and restored business behavior. A complete collection writes `failover.jsonl` for the existing scale evaluator. The separate `exercises.json` retains raw record digests, time deltas, loss and failure details even for unsuccessful assessments.

Build `scope` by copying the registered environment and adding `full_agent=true` and the allocation's run_id, attempt_id, version, mode, scope, observer, binary_digest, config_digest, plan_digest, inventory_digest and workload. Add its canonical `scope_digest` and `source=full_agent` to the existing independent scale seal. Place that private file at `$ATTEMPT/observer.json`. Add the following pinned files to the attempt. Each JSONL row includes `scope_digest`, `environment` and `observer`.

| File | Required evidence |
|---|---|
| `hours.jsonl` | A complete node census for each consecutive hour from the binding time. Include CPU, RSS, Map, FD, thread, disk, queue and P99 peaks, separate byte counts, loss, hard stops, process roll and host restart evidence. P0 requires 24 hours. P1 requires a seven-day production pilot. Longer registered fleet periods apply in full. |
| `quality.jsonl` | One blind row per launch with `launch_id`, `blind=true`, truth and observed root, label and affected-rank sets. Keep `observed=null` for missing results. The diagnosis scorer recomputes attribution and false-confirmation gates. Prediction claims need a separate [intervention review](../diagnosis/README.md#preregistered-intervention-reviews). |
| `components.jsonl` | Component, registered and passed counts, and MEASURED, FAIL, MISSING, UNSUPPORTED or SYNTHETIC status. The last three require a reason and cannot satisfy required checks. For measured and failed rows include `report_digest` of `evidence-<digest>` containing the same scope, environment, component and observer, `measured=true` and a `cases` object mapping case IDs to PASS, FAIL or SKIPPED. |
| `incident.etrace` | Exact offline evidence package independently read by all three reviewers. |

The independent approval system exports a private `etrace.production-review/v1` register with `expires_at_ns`, `subject` and `approvals`. Its subject contains scope, manifest_digest, package_digest, path_digest, unknowns_digest, next_capture_digest and a `files` map pinning observer.json, observations.jsonl, hours.jsonl, components.jsonl and quality.jsonl. Each distinct reviewer records role (sre, framework or platform), reviewer ID, approved_ns, canonical subject_digest, decision, offline flag and independently computed package, path, unknowns and next-capture digests. All three must agree offline. The trusted register authenticates reviewers. The SHA-256 pin checks that the register has remained unchanged.

```sh
python3 benchmark/fleet/production_review.py approved.json "$ATTEMPT" \
  --approval "$REGISTER" --approval-sha256 "$REGISTER_SHA256" --out "$ATTEMPT/review.json"
```

This recomputes scale, throughput, tail, recovery, soak and diagnosis gates using the original evidence. Exit codes are 0 for a scoped pass, 1 for failed gates, 2 for invalid data and 77 for missing prerequisites. Unsupported components remain visible separately. `signed_off_for_scope` applies only to the reviewed attempt. `release_eligible` stays false. Retain independent passing records for each lower tier and run a separate combined trial before claiming simultaneous fleet and job capacity.

## Fleet Operator compatibility

Omitting `spec.bindingMode` preserves legacy single-process selection. For multi-process trials, follow the [Fleet rollout procedure](../../docs/fleet.md#同一作业的进程级多绑定). Update the CRD, RBAC and Operator first. Enable `agent.control.multiBindings` with a trusted node UID map, cluster UID, tenant, mTLS, and a dedicated control token. Only the trusted scheduler or administrator may write policies. Set `spec.bindingMode=multi` with an explicit process inventory, cluster UID, attempt ID and monotonic generation. The launcher must select the approved per-process socket before SDK startup. The Operator rejects conflicting Agent endpoints and unsupported protocol versions.

Capture `GET /api/v2/control/status` for every node before the trial. Record the instance, boot ID, effective limits and configuration digest. Correlate each binding receipt with its original policy UID, binding ID, generation and request ID. Each request contains at most 64 entries and 256 KiB. The Operator persists prepare intents and rolls back newly requested bindings on incomplete activation. Verify `status.observedGeneration`, `bindingPhase=ACTIVE`, the two counts and each page digest against an independent process inventory. Exercise expiration, lost acknowledgements, a single container restart with PID reuse, stale revocation, and controller takeover. Verify unmodified peers, distinct senders and tenant isolation with independent node observations. Revoke the original generation and wait for confirmed cleanup before downgrading. Controller race tests cover orchestration and receipt handling. Hardware acceptance still requires the real sender, probe, budget and failure observations above.

## Verify the progression across trials

Keep the pinned register outside the attempt directories. It has schema `etrace.progression/v1`, one `commit`, `binary_digest`, `mode` and an `approvals` object mapping each step to its approval file SHA-256. Put each original plan, approval file and evidence directory at `$ROOT/<step>/plan`, `$ROOT/<step>/approval` and `$ROOT/<step>/trial/`. Preserve the private permissions required by the review.

```sh
python3 -B benchmark/fleet/progression.py "$ROOT" \
  --register "$PINNED_REGISTER" --register-sha256 "$REGISTER_SHA256" \
  --out "$ROOT/progression.json"
```

The verifier replays the independent reviews for F0-1, F0-10, F1-50, F1-100, F2-500, F3-2000 and F4-10000 in that order. The G0–G5 series may run independently. Each step must begin after its predecessor was reviewed. The combined trial follows both series. Missing, expired, failed or reused attempts cannot advance a series. Keep the original evidence and inspect the missing, failed and blocked steps. A successful replay still requires a separate release decision.
