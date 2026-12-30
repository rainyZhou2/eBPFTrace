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

## Fleet Operator compatibility

Omitting `spec.bindingMode` preserves legacy single-process selection. For multi-process trials, follow the [Fleet rollout procedure](../../docs/fleet.md#同一作业的进程级多绑定). Update the CRD, RBAC and Operator first. Enable `agent.control.multiBindings` with a trusted node UID map, cluster UID, tenant, mTLS, and a dedicated control token. Only the trusted scheduler or administrator may write policies. Set `spec.bindingMode=multi` with an explicit process inventory, cluster UID, attempt ID and monotonic generation. The launcher must select the approved per-process socket before SDK startup. The Operator rejects conflicting Agent endpoints and unsupported protocol versions.

Capture `GET /api/v2/control/status` for every node before the trial. Record the instance, boot ID, effective limits and configuration digest. Correlate each binding receipt with its original policy UID, binding ID, generation and request ID. Each request contains at most 64 entries and 256 KiB. The Operator persists prepare intents and rolls back newly requested bindings on incomplete activation. Verify `status.observedGeneration`, `bindingPhase=ACTIVE`, the two counts and each page digest against an independent process inventory. Exercise expiration, lost acknowledgements, a single container restart with PID reuse, stale revocation, and controller takeover. Verify unmodified peers, distinct senders and tenant isolation with independent node observations. Revoke the original generation and wait for confirmed cleanup before downgrading. Controller race tests cover orchestration and receipt handling. Hardware acceptance still requires the real sender, probe, budget and failure observations above.
