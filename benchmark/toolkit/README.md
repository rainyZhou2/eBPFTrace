# Temporary cluster recording

Use the optional scheduler adapter on trusted Linux machines with Python 3.9+. Keep `benchmark/diagnosis/{assurance,allocation,bounded}.py` beside this directory in the source layout. Install the scripts and interpreter from an administrator-owned location. Every node must already be authorized by its scheduler. The coordinator connects to existing tasks. Kubernetes Job checks are opt-in, use explicit client certificates and perform only named GET requests.

## Before recording

Use an absolute, owned, mode 0700 directory for each task and socket root. Use fresh paths under a filesystem that supports hard links and directory fsync. One rank runs per distinct process. Ranks sharing a node require one node identity, boot and hostname, and distinct host PIDs. Each task then needs a rank and an absolute host_budget path in its lease. Pin the exact budget file SHA-256 in config_digest. The scheduler reserves max_capture_bytes per rank and provides private endpoints keyed by node_uid/rank-N. Single-rank hosts retain their original endpoint. This contract covers process recording. Device ownership needs separate measurements. The scheduler issues a JSON plan with exactly these fields.

| Fields | Contract |
|---|---|
| `schema` | `etrace.cluster/v1` |
| `run_id`, `attempt_id`, `allocation_id`, `tenant`, `job_id` | Stable identifiers from the dedicated allocation |
| `expires_ns` | UTC expiry including setup, recording, sealing and recovery time |
| `config_digest`, `max_capture_bytes`, `max_clock_error_ns` | Approved policy SHA-256, byte ceiling per rank up to 4 GiB, clock error ceiling |
| `nodes` | One to 1,024 entries with `node_uid`, `boot_id`, `host_tgid`, `process_birth`, contiguous zero-based `rank`. Optional `host_id` is the actual hostname when it differs from the scheduler node ID |
| `group_uuid`, `membership_epoch` | Optional pair, the actual communicator ID and a positive integer epoch. Older plans keep the attempt ID and epoch 1 |

For exclusive GPU allocations include the group pair and add `device` (physical GPU UUID), `generation` (positive integer) and `authorization_ref` (independent grant ID) together on each GPU rank. One device per rank is supported in this contract. A shared device, a MIG partition or a process spanning several GPUs requires a separate ownership model. Keep those plans at process scope. The signed-off plan pins identities. Device presence on a host alone leaves `device_process_binding_unverified` in the recording.

To accept application events, set `"sdk": true` on the target and provide an absolute `sdk_directory` only in the corresponding private node lease. Prepare a fresh recorder-owned directory with mode 0700 for the same UID or 0710 with the producer's group. The producer needs traversal permission through all ancestors. Point the application SDK at `<sdk_directory>/rank-<rank>.sock`. The node checks directory identity again before launching the recorder. The recorder pins the sender PID and UID. Missing required SDK evidence fails collection. Use a fresh directory for retries because the socket lock survives shutdown.

For a common cut, provide the [independent v2 coverage receipt](../../api/proto/etrace/archive/v1/README.md#independent-membership-coverage) and its SHA-256 through a trusted channel. The merge may resolve the device gap only for that invocation after matching the exclusive ownership interval, rank, boot, PID, process birth, PID namespace, delivery ledger and a scoped CUPTI kernel or copy interval including uncertainty within the requested cut. Other gaps, missing streams, incomplete persistence or a scope conflict still block verification. The original archive remains unchanged. The merged archive requires independent reverification. Device binding alone establishes neither a protocol stall nor recoverable GPU time.

`process_birth` is field 22 of Linux `/proc/PID/stat`, converted to ns by integer division after multiplying by 1,000,000,000. Use the scheduler's independent authority channel to install a private read-only node lease with the same `allocation_id`, `node_uid`, `expires_ns`, pinned `binary_digest`, `plan_digest`, `duration_s`, `clock_sample_ns`, `clock_error_ns`, and affirmative `dedicated`, `permitted`, `probes` from an actual preflight. The latest clock check must be within 30 s. The plan digest covers the complete canonical plan, including the configuration digest. Canonical JSON uses Python `json.dumps(value, sort_keys=True, separators=(",",":"), allow_nan=False)` plus one LF, encoded as UTF-8. Hash the exact installed binary bytes. The scheduler must enforce lease scope, storage reservation and process-group expiry independently of the task. File hashes alone do not establish authority.

## Running

On each authorized Linux task, the scheduler runs a single worker. Its only executable input is the trusted binary supplied by the scheduler and pinned by the lease.

```sh
benchmark/toolkit/cluster_node.py --cluster-plan /allocation/plan.json \
  --lease /allocation/lease.json --binary /opt/etrace/bin/etrace \
  --directory /allocation/evidence --socket-root /allocation/control
```

The default transport uses private Unix sockets at `ROOT/<first 32 hex characters of sha256(slot)>.sock`. A slot is the node UID on single-rank hosts and `node_uid/rank-N` on shared hosts. Local workers can share this root. Remote workers can use the direct TLS transport described below or a site-authorized bridge with independent authentication and expiry. Activate the adapter explicitly.

```sh
export ETRACE_SCHEDULER_ROOT=/allocation/control
export ETRACE_SCHEDULER_ADAPTER="$PWD/benchmark/toolkit/cluster_capture.py"
etrace record --cluster-plan /allocation/plan.json --duration 60s --out-dir /allocation/run-001
```

The protocol is one newline-terminated JSON request and response per private stream connection, up to 64 KiB. `scheduler.py` defines request IDs and acceptance checks. Prepare verifies identity and budgets. Arm writes the immutable reservation before recording. Any denied mandatory target aborts the group. Capture invokes the existing recorder with `--run-manifest` and `--rank`. Seal verifies the bundle with `inspect` and checks identity. Collect returns a size and digest. Close runs on failures too. Independently verify resource cleanup before another attempt.

The coordinator publishes the original `plan.json`, immutable expected `run.json`, separate `capture_receipts.jsonl` and a `manifest.json`. By default only manifests move over the control channel. For out-of-band collection the scheduler retrieves `<plan_digest>.etrace` from single-rank hosts or `<plan_digest>.rank-N.etrace` from shared hosts and verifies the file SHA-256 against the receipt.

## Retrieving selected ranks

Allow downloads only by setting `"download": true` in each approved rank's independent lease. Request specific ranks and a total file budget at the coordinator. The default and maximum total is 4 GiB. The coordinator admits complete files in ascending rank order while budget remains. Set the allocation expiry to include transfer and cleanup time. The coordinator reserves a cleanup interval within a run deadline capped at recording duration plus 120 seconds.

```sh
etrace record --cluster-plan /allocation/plan.json --duration 60s --out-dir /allocation/run-002 \
  --fetch-rank 0 --fetch-rank 3 --fetch-max-bytes 268435456
etrace merge --manifest /allocation/run-002/run.json --out merged.etrace
```

After Collect and before Close, a worker that advertises `etrace.bundle-chunk/v1` accepts `Fetch` for its own sealed file. The canonical request binds the allocation, inventory SHA-256, rank, file SHA-256, size, aligned byte offset and length. Each reply has an 8-byte `ETRCBL01` marker, 32-byte binary request ID, 32-byte binary chunk SHA-256, 4-byte big-endian length and up to 1 MiB of data. A bridge must preserve binary frames. The coordinator retries truncated or corrupt chunks and transient connection failures with the same request ID, up to three attempts of at most five seconds each within the shared deadline.

The coordinator flushes each private temporary file, rechecks the whole file against the sealed SHA-256 and links it as read-only `rank-N.etrace` without replacing existing files. The immutable `retrieval.json` binds the original inventory hash to completed files, missing requests and unrequested ranks. Its digest appears in `manifest.json`. A failed Prepare or Arm still cancels the whole group. Later failures preserve verified ranks and return a nonzero exit code with `PARTIAL` when any requested files were retrieved. Check `restored` separately. Keep the expected inventory intact and allocate fresh paths and IDs for new attempts. File hashes establish integrity only. Verify device attribution and distributed retention independently.

## Direct scheduler TLS

Supply `--scheduler-tls /allocation/node-tls.json` in place of `--socket-root` on each worker and `--scheduler-tls /allocation/coordinator-tls.json` on the coordinator. This selects TLS 1.3 for control and evidence with mutual certificate validation and per-slot leaf certificate pinning. There is no automatic fallback to sockets. Provision the configuration independently from the plan and restrict network access to the authorized peers.

Each private JSON file has exactly five required values plus the peer map.

| Field | Contract |
|---|---|
| `schema` | `etrace.scheduler-tls/v1` |
| `plan_digest` | SHA-256 of the canonical approved plan |
| `ca`, `certificate`, `key` | Absolute paths to the trusted peer CA, local PEM certificate chain and local unencrypted PEM key |
| `peers` | Object keyed by slot, containing the worker's own slot on the worker and all approved slots on the coordinator |

Each peer entry contains exactly `ip`, `port` and `peer_sha256`. Use the worker's concrete IPv4 or IPv6 address and TCP port on both sides. The server certificate must include that IP in its subject alternative names. The worker pins the coordinator's certificate and the coordinator pins the worker's certificate using lowercase SHA-256 of the DER leaf bytes. Give each worker its own endpoint. Keep all configuration and TLS files owned by the task user with mode 0600 or 0400 and no links inside private mode 0700 directories. Rotate certificates and pins between allocations. Omit TLS flags and download options to return to local manifest-only operation.

## Pre-authorized Kubernetes Jobs

Use one scheduler-provisioned, single-attempt Job per rank. Set `parallelism` and `completions` to 1, `backoffLimit` to 0, and `activeDeadlineSeconds` so the Job expires by the allocation deadline. The Pod needs the site's approved host PID access and `restartPolicy: Never`. Annotate the Job's Pod template with `etrace.io/plan-digest` and `etrace.io/rank` using the canonical plan SHA-256 and the decimal rank. Supply the actual Node UID and hostname in the plan. The recorder uses the host's hostname, so the scheduler must arrange a matching hostname for its task. Keep each pinned worker certificate valid for its Pod IP.

Add `--kubernetes-jobs /allocation/jobs.json` alongside `--scheduler-tls` on the coordinator. The scheduler provisions this private file after Pods start. It contains `schema` set to `etrace.kubernetes-jobs/v1`, `plan_digest`, `namespace`, API server `ip` and `port`, absolute `ca`, `certificate` and `key` paths for independent Kubernetes mTLS, and `slots`. Use exactly the TLS slot keys. Set each value to an object with `job`, `job_uid`, `pod`, `pod_uid` and `node` (Node name). Restrict this client to GET on those Jobs, Pods and Nodes. The adapter does not use a default kubeconfig, a bearer token or the worker certificates for API access.

Before Capture and Collect the coordinator checks the pinned UIDs, Job lifetime and attempt, Pod controller and readiness, annotations, Pod IP, assigned node and boot. An API failure or replacement stops that stage and invokes Close. Up to four checks run concurrently with a shared 20-second limit per stage. Budget six API requests per rank. Preserve `kubernetes.json` and its digest in the result for audit. The scheduler remains responsible for Pod expiry and independent cleanup when a coordinator disappears. Older builds require the original process-only plan and external Job checks.
