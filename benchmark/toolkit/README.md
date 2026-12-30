# Temporary cluster recording

Use the optional scheduler adapter on trusted Linux machines with Python 3.9+. It has no SSH, Kubernetes discovery, token loading or service installation path. Keep `benchmark/diagnosis/{assurance,allocation,bounded}.py` beside this directory in the source layout. Install the scripts and interpreter from an administrator-owned location. Every node must already be authorized by its scheduler. A site can proxy the same framed protocol from dedicated Kubernetes Job tasks to the coordinator's private Unix sockets.

## Before recording

Use an absolute, owned, mode 0700 directory for each task and socket root. Use fresh paths under a filesystem that supports hard links and directory fsync. One rank runs per distinct process. Ranks sharing a node require one node identity, boot and hostname, and distinct host PIDs. Each task then needs a rank and an absolute host_budget path in its lease. Pin the exact budget file SHA-256 in config_digest. The scheduler reserves max_capture_bytes per rank and provides private endpoints keyed by node_uid/rank-N. Single-rank hosts retain their original endpoint. This contract covers process recording. Device ownership needs separate measurements. The scheduler issues a JSON plan with exactly these fields.

| Fields | Contract |
|---|---|
| `schema` | `etrace.cluster/v1` |
| `run_id`, `attempt_id`, `allocation_id`, `tenant`, `job_id` | Stable identifiers from the dedicated allocation |
| `expires_ns` | UTC expiry including setup, recording, sealing and recovery time |
| `config_digest`, `max_capture_bytes`, `max_clock_error_ns` | Approved policy SHA-256, byte ceiling per node up to 4 GiB, clock error ceiling |
| `nodes` | One to 1,024 entries with `node_uid`, `boot_id`, `host_tgid`, `process_birth`, contiguous zero-based `rank`. Optional `host_id` is the actual hostname when it differs from the scheduler node ID |

`process_birth` is field 22 of Linux `/proc/PID/stat`, converted to ns by integer division after multiplying by 1,000,000,000. Use the scheduler's independent authority channel to install a private read-only node lease with the same `allocation_id`, `node_uid`, `expires_ns`, pinned `binary_digest`, `plan_digest`, `duration_s`, `clock_sample_ns`, `clock_error_ns`, and affirmative `dedicated`, `permitted`, `probes` from an actual preflight. The latest clock check must be within 30 s. The plan digest covers the complete canonical plan, including the configuration digest. Canonical JSON uses Python `json.dumps(value, sort_keys=True, separators=(",",":"), allow_nan=False)` plus one LF, encoded as UTF-8. Hash the exact installed binary bytes. The scheduler must enforce lease scope, storage reservation and process-group expiry independently of the task. File hashes alone do not establish authority.

## Running

On each authorized Linux task, the scheduler runs a single worker. Its only executable input is the trusted binary supplied by the scheduler and pinned by the lease.

```sh
benchmark/toolkit/cluster_node.py --cluster-plan /allocation/plan.json \
  --lease /allocation/lease.json --binary /opt/etrace/bin/etrace \
  --directory /allocation/evidence --socket-root /allocation/control
```

On the coordinator, make all pre-authorized endpoints available at `ROOT/<first 32 hex characters of sha256(node_uid)>.sock`. Local workers can share this root directly. A distributed installation needs a site-authorized bridge, including independent authentication and expiry. Activate the adapter explicitly.

```sh
export ETRACE_SCHEDULER_ROOT=/allocation/control
export ETRACE_SCHEDULER_ADAPTER="$PWD/benchmark/toolkit/cluster_capture.py"
etrace record --cluster-plan /allocation/plan.json --duration 60s --out-dir /allocation/run-001
```

The protocol is one newline-terminated JSON request and response per private stream connection, up to 64 KiB. `scheduler.py` defines request IDs and acceptance checks. Prepare verifies identity and budgets. Arm writes the immutable reservation before recording. Any denied mandatory target aborts the group. Capture invokes the existing recorder with `--run-manifest` and `--rank`. Seal verifies the bundle with `inspect` and checks identity. Collect returns a size and digest. Close runs on failures too. Independently verify resource cleanup before another attempt.

The coordinator publishes the original `plan.json`, immutable expected `run.json`, separate `capture_receipts.jsonl` and a `manifest.json`. Only manifests move over the control socket. The scheduler retrieves selected files from each task's `<plan_digest>.etrace`, verifies the file SHA-256 from the receipt and places them beside `run.json` as `rank-N.etrace`. Run `etrace merge --manifest /allocation/run-001/run.json --out merged.etrace`. Preserve missing ranks, never edit the expected inventory. Keep failed attempts and allocate new run IDs for retries. Read `restored` separately from `status`. Neither successful recording nor local checksum verification establishes device attribution or distributed durability.
