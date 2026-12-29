# Read-only storage bridge

`etrace_storage.py` accepts a bounded JSON capture from an authorized, immutable export on stdin. It never contacts a storage server, changes placement, reads object data or accepts a tenant name. It emits one protobuf-JSON `FactBatch` for the host, job and cluster selected by the operator. The Collector assigns the tenant and checks its `etrace-storage` grant for every storage or topology fact. Use a separate protected TLS push configuration and credential for each authorized host and job. A capture containing multiple hosts must pass through the bridge once per host.

```sh
set -o pipefail
python3 sdk/storage/etrace_storage.py --cluster cluster --job job --host server \
  --manifest < capture.json > server.manifest.json
python3 sdk/storage/etrace_storage.py --cluster cluster --job job --host server \
  < capture.json | etrace causality-push -config /run/etrace/server-push.yaml
```

Set `input: "-"`, `input_format: json`, and the approved Collector target, token reference and TLS CA in the push configuration. Run the executable from the repository or install the three Python files together. Python 3.9+ and the standard library suffice. Restrict access to stdin captures, manifests, credentials and temporary files. Check the pipeline exit status and compare the manifest's `batchId` when retrying. The bridge leaves the original capture unchanged. Delivery is idempotent for identical input. Retain the export until each host is acknowledged. A partial export can leave an unresolved dependency.

## Agent delivery

For local credential checks use a dedicated long-running producer, an absolute `causality.sdk_socket` and its live `causality.storage_source_pid`. Pin the producer before the Agent starts and keep it alive through ingestion. The Agent credential needs the matching storage grant and a workload grant for checkpoint waits. Install the shared `sdk/framework/etrace_capabilities.py` module alongside the storage bridge or include that directory on `PYTHONPATH`.

Call `etrace_storage_agent.submit(path, batch)` with the result of `etrace_storage.export` from the pinned process. The CLI accepts `--agent-socket` for a supervisor that preserves the pinned PID across exec. All required payload tags are checked before transmission. The transport has a five-second batch deadline, up to six send attempts per datagram and a 1,024-event limit. The Agent has a separate lifetime budget of 1,024 distinct sources shared across providers. This export format uses one source per immutable event. Use the TLS batch route for sustained high-cardinality exports. Retain the input until the Agent persistence counters and Collector records are checked. A `submitted` count confirms only socket writes. A failed send can leave a partial batch. Never send the same input through both routes because the Agent binds process identity to local I/O records.

## Capture v1

The executable fixtures in [test_storage.py](../../test/sdk/test_storage.py) show the full envelope, pagination, failures, retries, replicas and multipart fields. Only provide tokens assigned by the installation's authorized mapping service. File IDs, device IDs, object and bucket tokens must be opaque. Do not substitute paths, serial numbers, customer identifiers or object keys. A device path in a Sentinel target is used only for local cross-checking. The bridge cannot authenticate a fabricated input file. Verify the upstream snapshot hash, provenance, policy and host-to-device registry in the trusted exporter before invoking it. Reusing a capture ID for a different execution is invalid.

- Supply `version=1`, `capture_id`, `job`, `cluster`, `backend`, `snapshot_ref`, `policy_hash`, `generation`, `observed_ns`, `valid_from_ns`, `valid_until_ns`, `clock_error_ns` and `targets`. Times are integer Unix nanoseconds. The validity interval is half-open and must cover the I/O and ACK including clock uncertainty. The supplied validity interval must come from placement history. A single observation cannot establish it.
- Each target contains `id`, `host`, `host_boot`, `device`, `device_generation`, `target_generation` and optionally `kind` from `nvme`, `ssd`, `block_device`. Device and target generation changes create distinct identities.
- For `backend=3fs`, supply a verified `snapshot.storage.3fsrf.io/v1alpha1` snapshot as `snapshot`, and the immutable Sentinel report pages as `history_pages`. Select one snapshot hash per invocation. The bridge tracks that frame's own `nextOffset` until the declared workload total is reached. It pins policy, cluster, observation and configuration, then follows the trusted workload table through chains and ordered target IDs. Registry `nodeId`, `physicalDevice` and `diskIndex` must agree with the snapshot. Only include registry entries for this job's table. Use the original upstream workload ID or an authorized stable mapping of it throughout the export.
- For `backend=object`, supply `complete`, `missing_reasons`, `endpoint_scope` and independent `routes`. A route names the endpoint, bucket token, object token, version, optional upload and part, request ID, attempt and target. A missing version cannot support a physical hit. A topology-only export can retain known target mappings with no object routes.
- `--topology-only` emits just the mappings. `--manifest` returns the batch ID, event count, emitted types, validity, snapshot metadata, pagination status, gaps and original Sentinel exposure, co-occurrence and unknown causality. Neither mode promotes a topology association into an execution dependency.

## Execution records

One envelope describes one checkpoint shard and future generation. Omit all execution fields for topology-only input. The bridge rejects malformed records before printing a batch. Separate asynchronous submission from its actual join.

| Record | Required evidence |
| --- | --- |
| `checkpoint` | ID, shard, future ID, common commit/future generation, job attempt, rank and step |
| `requests[]` | Client request ID, attempt, READ or WRITE, issue time and byte range. For 3FS include file ID/generation, chunk ID, table and chain IDs and versions. For object storage include the versioned route keys. |
| `services[]` | Matching client key, actual hit, target, host boot, device and generation, I/O ID, byte range, issue, completion, status, replica role and fragment ID. Include an ACK time and status only if observed. A sequential retry references a preceding failed, timed out or cancelled I/O ID in `retry_of` and supplies `backoff_ns`. |
| `commit` | Host, request ID, attempt, timestamp, status, predicate, required count and the exact accepted I/O IDs. ANY names one observed winner. QUORUM requires independent fragments and targets, and decoded reads name the decode timestamp. Multipart ALL names the completed upload, exact object identity, total range, Complete status and metadata status. |
| `join` | Observed host wait interval and status for the same future ID and generation. A successful join emits a consumption point and a training CHECKPOINT_WAIT phase with its boundary reference. Without a join the bridge emits no consumer. |

Use separate records for independent physical operations. Set `completed_length` to the actual positive byte count of a short write. A short completion can be recorded alone. Successful delivery needs a contiguous, nonoverlapping set of completed ranges, listed in the acknowledging service's `segments`. A buffered write requires an observed durable flush after all included completions and before the ACK. Where available attach `writeback_id`, `dirty_ns`, and `writeback_ns` to every segment. The bridge checks their ordering and preserves the shared writeback identity. A cache hit cannot establish durability.

For one merged physical I/O, supply one `physical_id` and an ordered `merged` list of client request ID and attempt pairs. The full ranges must exactly partition the physical operation and identify the same file generation or object version. Each participating request receives a service projection with its own actual byte range and the same physical identity. Count time once per physical identity. A secondary request needs its own `io_id`, `ack_ns` and `ack_status` to participate in a commit. A primary ACK never confirms a secondary request. For unavailable request evidence, use topology-only mode and keep the upstream gap reason. The exporter allows 32 MiB of input, 256 history pages, 16,384 events per capture across hosts, and at most 4,096 facts or 8 MiB of JSON per output batch.

### Delay controls and replica races

For a delay assessment, attach a 64-character lowercase hex `context_digest` to the service and each control. Derive it from the same workload definition, sizes, input lengths, batch, clock frequency and throttling, cache state, concurrency, placement, rank and background load. The authorized exporter must verify these conditions and rule out a shared slowdown. Set `controls.independent` accordingly. Each of the following fields in `controls` names a different service `io_id` in the same capture.

| Field | Required observation |
| --- | --- |
| `before` | The same device and generation before the service starts |
| `local` | An overlapping operation on another device on the same host |
| `peer`, `healthy_device` | Overlapping operations on distinct remote devices |

Use separate successful first-attempt requests with matching operation, length, placement and context. Export every participating host. L2 requires exact clock bounds, an ALL commit, a strictly last ACK and a join that actually blocked. The interval is capped by the observed wait and competing acknowledgements. Preserve measured clock uncertainty even when that prevents L2.

For a non-multipart ANY or QUORUM, `commit.replay_gate.candidates` must enumerate all service IDs of that attempt, including the non-winners, with at most 64 entries. Supply `complete`, `no_cancellation` and `equivalent` as true only when independently observed. All candidates must have succeeded and been acknowledged. Replay checks timing and dependencies before recomputing the winner or quorum. Omit the gate when proof is unavailable. Keep `accepted` tied to the actual commit in either case.

## Operations and replay

Apply the additive ClickHouse migration before enabling new producers. The materialized view writes resource fingerprints, validity, receipt time and source IDs into `causality_resource_index_v1` with the raw-fact TTL. The fingerprint includes scope and generation. The query re-reads original events within the requested tenant, explicitly authorized jobs and receipt cutoff. It uses candidates to order the bounded job scans. Older facts without index rows remain eligible for a bounded scan. The immutable input includes relevant placement records and their highest observed timestamp. Replaying a revision does not consult live Sentinel or object storage.

Conflicting device generations for one target at the operation time produce `ambiguous_topology`. Missing routes, gaps, partial frames or uncertain boundaries block verified attribution. Inspect `incomplete_topology`, `unverified_storage_retry`, `missing_storage_evidence` and `checkpoint_not_joined` before expanding the window. Roll out one cluster and job first. Compare raw counts, accepted batches, partial results, query time, index amplification and last successful snapshot. To roll back, stop the bridge, wait for in-flight uploads, and restore compatible readers before the previous writer. Leave the additive tables and versioned evidence in place until retention expires.

## Kubernetes and CMDB history

Run `python3 sdk/storage/etrace_topology.py --job job --cluster cluster --host server` against a frozen authorized inventory on stdin. Add `--manifest` for page counts, terminal revisions, coverage and batch ID. Each invocation covers one node UID and boot. Rotate the envelope on boot changes. Use the same capture metadata, timestamps and half-open history interval as above.

The original `kubernetes.node`, `kubernetes.pods` and `cmdb` inventory format remains supported. For multiple pages, replace `pods` with `kubernetes.pages` containing PodList responses plus their request `cursor`. Start with the empty cursor. Copy the previous response's opaque `metadata.continue` exactly and pin `metadata.resourceVersion`. For CMDB, keep `node_uid`, `boot_id`, `generation`, `rack` and `revision` on the inventory and move `nics` and `paths` into each `cmdb.pages` entry with that revision, request `cursor` and response `next_cursor`. Supply complete path groups. Missing pages, repeated identities, expired streams and changes of revision require a fresh list.

Both inputs accept ordered `changes` with `type` (ADDED, MODIFIED or DELETED), `object`, `previous_revision`, `effective_ns` and `observed_ns`. Kubernetes uses the watch object's UID and resourceVersion. CMDB records also supply `revision` and `kind` (nic, path or rack). Include the previous cursor from the trusted reader. Do not infer continuity from consecutive numeric versions or use arrival time as effective time. The exporter closes old intervals and starts replacements at the effective time. A new end bound is visible only once the change was observed. Pod, container, rack, NIC, path and member records can narrow their parent interval using `valid_from_ns`, `valid_until_ns` and specify `observed_ns`. Keep frozen inputs for replay and publish complete bounded windows. Inputs allow 16 MiB, 256 pages and 4,096 changes per source with the normal per-host output limits. See [the inventory tests](../../test/sdk/test_storage_topology.py).

### Live inventory reader

Use an empty, owner-only archive on a local durable filesystem. Grant read-only access to the selected node, pods and CMDB inventory. Bearer credentials are read from files on each request. Both origins require certificate verification. Assign separate archive directories for each job, boot policy and source pair.

```sh
python3 sdk/storage/inventory_watch.py --archive /var/lib/etrace/inventory \
  --cluster lab --job job --host node1 --generation 4 --clock-error-ns 25000 \
  --policy-hash "$POLICY_HASH" --kubernetes https://kubernetes.default.svc \
  --kubernetes-ca /run/k8s/ca.crt --kubernetes-token-file /run/k8s/token \
  --cmdb https://inventory.lab --cmdb-ca /run/cmdb/ca.crt \
  --cmdb-token-file /run/cmdb/token --cycles 12 --interval 10
```

The first list initializes a cursor. Each later cycle fetches fresh paginated lists, watches from the last saved revisions to the new revisions and compares the reconstructed inventories. The reader accepts only equality of opaque resource versions. A matching Kubernetes BOOKMARK can establish the final revision. HTTP 410, an expired event, an unobserved final revision, host replacement or inconsistent changes produce a GAP and a fresh anchor. For changed pods the deployment must set a trusted `etrace.io/effective-ns` annotation for each transition, including removal. Missing or stale timestamps lose continuity. Kubernetes arrivals alone cannot establish the effective time. Watches without an exact ending resource version can yield frequent gaps on busy clusters. Intervals exclude both lists' acquisition time and clock error. Treat those excluded spans as unobserved.

The CMDB adapter reads `GET /v1/nodes/{host}/inventory?limit=256&cursor=...`. Repeat node_uid, boot_id, generation, rack and revision on each page and supply nics, paths and optional next_cursor. Its newline-delimited watch uses the same path with `watch=true`, `revision` and `timeoutSeconds`. Use the ordered changes described above. CMDB must preserve the previous revision. Configure any translation from a site's native schema at the read-only service boundary.

Each COMPLETE line identifies an immutable window for `etrace_topology.py`. Retain the window until the Collector acknowledges its batch ID. A locked archive stores the next cursor and a pending transaction. Restart rechecks the published checksum before advancing. Limits include 256 pages, 16 MiB per archived document, 4096 changes per source and 256 existing directory entries before publication. Rotate acknowledged windows and monitor GAP, archive capacity, read errors and last successful publication. Exit codes are 0 for normal completion, 1 for a run containing gaps and 2 for invalid input or unavailable services. Stop the reader and preserve the archive to roll back. The existing offline bridge remains available.
