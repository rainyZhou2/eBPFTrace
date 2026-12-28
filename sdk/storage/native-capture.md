# Native checkpoint and object capture

Build the C++20 library with `make -C sdk/storage OUT=/tmp/etrace-storage-build`. Link the application with `libetrace_storage_capture.a`, zlib and pthreads. Include [storage_capture.h](storage_capture.h). No server binary is patched. Integrate at the client request, actual target I/O and application future boundaries. [The native integration test](../../test/sdk/storage_capture.cpp) exercises the API without requiring a storage cluster.

## Source lifecycle

Use one `etrace::storage::Journal` for each role, host, boot and capture. Supply the same job, cluster, immutable placement snapshot reference and unique capture ID to participating processes through the trusted job control plane. A capture covers one checkpoint shard and future generation. Use an owner-only local directory, short opaque identifiers and Unix nanoseconds with the calibration uncertainty in the placement envelope. Paths, bucket names, object keys, request bodies and credentials must stay outside all hook arguments.

Constructor failure raises an exception. Isolate initialization from the application's storage path. Hooks are safe for concurrent producers within one process and return false on overflow, invalid identities, wrong role or fork. They copy borrowed views into a bounded queue without performing file I/O. Preserve application return values and inspect `dropped()`. Once a record is lost the journal cannot be published. A capture allows up to 65,536 records and 32 MiB. Queue capacity defaults to 1,024 records and accepts 1 through 16,384. Use a new journal after fork.

The thread that constructed the journal owns `flush()` and `seal()`. Invoke flush periodically from that control thread outside latency-sensitive callbacks. It drains the current queue and fsyncs an exclusive staging file. Stop producers before sealing. Seal drains, writes the terminal count and CRC, fsyncs, publishes a non-overwriting hard link, removes the staging name and fsyncs the directory. Inspect both boolean results. The owner should handle control-thread allocation failures as incomplete captures. An unsealed destructor only closes the file. Retain failed `.pending` journals for local audit within the configured disk quota. They cannot produce facts. Use a dedicated local spool with a disk quota and filesystem supporting fsync and hard links. Never place the journal on the measured target.

## Instrumentation points

| Role | Calls and evidence |
|---|---|
| Client | Invoke `request` for each issued attempt. 3FS requires inode and generation, chunk, active table and chain versions. An object request requires an endpoint scope, opaque bucket and object tokens and a stable version. Record actual multipart upload and part numbers. |
| Server | Invoke `issue` only for a real physical hit, with actual target, device, both generations, fragment, replica role and byte range. Use the server's own observed object tuple for object service. Record `dispatch` only at device dispatch and `complete` on terminal status. Sequential retries identify the prior failed I/O and measured backoff. When dispatch is present the queue carries the retry link and the service references that queue. |
| Server | Invoke `durable` only after the actual successful flush barrier of a buffered write. Record `ack` at protocol acknowledgement with all split I/O IDs where applicable. A cache hit alone supplies no device record. For merged I/O set the observed physical ID and call `merge` with the ordered list of contributing request attempts. Call `merged_ack` for each independently acknowledged secondary request. Use `complete_write` for a measured short completion. Use `writeback` to correlate a dirty range and its actual writeback before the barrier. |
| Client | Invoke `commit` with the actual successful winner set and ALL, ANY or QUORUM predicate. EC reads include decoder begin and end timestamps. Use `multipart` for a completed upload, with part number zero on the aggregate, metadata status, aggregate offset and exact length. |
| Trainer | Invoke `checkpoint` with the original job attempt, rank, step, checkpoint, shard and future generation. Invoke `join` only for a measured wait on that future. Leave detached work without a consumer. |

## Native 3FS requests

Include [threefs_capture.h](threefs_capture.h) where the upstream [3FS storage RPC types](https://github.com/deepseek-ai/3FS/blob/main/src/fbs/storage/Common.h) are visible. Call `ThreeFSObserver::write` for a WriteReq or `read` for each BatchReadReq payload at RPC issue. Pass the inode token, file generation, chunk base and current table ID/version in FilePlacement. Bind the same actual payload using `update` with the server StorageEventTrace or `serve_read` with the server BatchReadReq, node and chosen target. Always supply an independently observed physical I/O. Neither a request log nor a successful update establishes a physical hit or ACK.

Both ends provide a synchronous, bounded mapper with `request(tag, payload_index)`, `chunk(id)`, `chain(id)`, `version(chain_version)`, `node(id)` and `target(id)` returning opaque strings. Bind the request token to the client generation and stable request ID as well as the payload index. Confirm the deployment's zero-based RPC retry counter. Reject deployments that reuse the same identity across unrelated attempts. Keep the file offset and target callback in the same byte coordinate system. The bridge verifies cluster, node, target, request, range, operation, chain and chunk independently. A failed hook poisons the journal. Use the original Journal completion, ACK, commit and join calls for their respective independently observed boundaries.

## Botocore integration

[etrace_s3.py](etrace_s3.py) registers and removes scoped Botocore GetObject, PutObject, UploadPart and CompleteMultipartUpload handlers. Install on a quiescent client with `with S3Observer(client, opaque) as observer:` around the original calls. The authorized mapping callback `opaque(kind, raw_value)` returns stable opaque tokens for endpoint, bucket, object, request and version. Use the same mapping service for independent server and placement observations. PutObject requires ContentLength. GetObject uses a full read or one exact closed byte range. Recorded time is the client API issue boundary. A response cannot establish application consumption or physical delivery.

After quiescing callers and leaving the context, check `observer.dropped` and call `observer.seal(path, placement, host=host, boot=boot, commit=independent_commit)`. Without an independent commit, omit the argument and the trainer's join. The client observer buffers at most 1,024 requests by default. For a retried call, request-created and response-received handlers record the actual attempt order and opaque wire request IDs. Server journals and placement routes use each wire ID and its one-based attempt. The final successful ID groups attempts. Only a pinned version can associate earlier GetObject failures with the same object. Other failed HTTP attempts remain audit records with no inferred physical hit. Missing request IDs, missing final versions, unsuccessful calls or inconsistent retry metadata prevent sealing.

For multipart uploads also map `upload` tokens, supply exact ContentLength on each part and observe Complete within the same context. Only the ordered part set with matching ETags and a successful versioned Complete can be exported. Up to 64 parts are supported. The independent ALL commit must include `metadata_status=SATISFIED` and the actual accepted I/O IDs. The observer never serializes ETags.

Use [etrace_minio.seal_server](etrace_minio.py) on a protected collector to bind selected [MinIO audit entries](https://github.com/minio/madmin-go/blob/main/logger/audit/entry.go) to independent device callbacks. Supply the expected deployment, host, boot, token mapper, scoped audit entries and hit rows with the same service fields as the JSON bridge plus operation, target_generation and buffered. Include Complete evidence for part writes. The adapter keeps only allowlisted tokens and device evidence in the sealed server journal. Do not persist raw audit headers or credentials in the eTrace spool. The adapter cannot recover backend disk IDs, completion times, writeback or acknowledgements from HTTP status. The offline test uses [Botocore 1.40.46](https://github.com/boto/botocore/blob/1.40.46/botocore/client.py) with Stubber.

## Export and rollback

Supply the trusted [placement envelope](README.md) without execution fields on stdin. Collect each sealed journal through an authenticated channel into a private directory. The operator independently supplies the allowed role, host, boot and file. CRC detects accidental corruption only. Verify file provenance before import. Run the following once per authorized host. Keep host credentials separate.

```sh
python3 sdk/storage/storage_capture.py --job job --cluster cluster --host trainer \
  --source client trainer trainer-boot /run/etrace/captures/client \
  --source server server boot /run/etrace/captures/server \
  --source trainer trainer trainer-boot /run/etrace/captures/trainer \
  < placement.json
```

The converter rejects unsealed, symlinked, foreign or oversized files and reuses the existing storage exporter for all placement, range, delivery and consumption validation. It emits one FactBatch to stdout. Add `--manifest` to inspect coverage before sending through the existing authenticated push path. One export accepts at most 256 sources and 32 MiB of journals. Monitor loss, fsync latency, spool capacity and rejected captures. Stop hooks, drain producers, seal complete captures and preserve already acknowledged batches during rollback. No storage placement or disk configuration changes are required.

## Native target and BIO callbacks

Use the typed callbacks when the application can preserve a logical target ID into a trusted device observer. The C++ and Go producers share the server journal. Each callback records an observed boundary. The importer reconstructs the per-request services, split sets, physical identities, merged extents, queue and service times, page lineage and flush relationships.

| Instrumentation boundary | 3FS | MinIO |
|---|---|---|
| Client RPC | `ThreeFSObserver::write` or `read` | Botocore `S3Observer` |
| Target selected by the server | `ThreeFSObserver::receive` on StorageEventTrace or `receive_read` on BatchReadReq | [Go Recorder.Open](minio/target.go) on the local disk handler using the mapped wire request ID |
| Dirtying and writeback of a buffered range | `Journal::dirty`, `page_writeback` | `Dirty`, `Writeback` |
| Submission, optional dispatch, completion | `submit_bio`, `dispatch_bio`, `end_bio` | `Submit`, `Dispatch`, `Complete` |
| Successful flush and actual protocol ACK | `flush_target`, `confirm` | `Flush`, `Confirm` |

Use a trusted device registry for target and device generations. Keep the callback's logical operation ID stable within the capture. Map every contributing target ID in file-byte order at BIO submission. Page and BIO IDs are opaque tokens with a positive generation per reuse. Record transferred bytes on success and zero on failure. A short successful write affects only the completed prefix. Later BIOs must cover the tail exactly before a successful ACK. A failed attempt gets no delivery ACK. When a later request explicitly retries it, carry its operation ID in retry_of and the observed backoff. Each acknowledged buffered target requires one common writeback ID across all its segments. Missing, overlapping, late or ambiguous evidence rejects the capture.

For Go, build the stdlib-only package under `sdk/storage/minio` in the instrumented server tree. Supply the host boot and snapshot scope to `New`. After draining the callbacks, call `Recorder.Seal` on an exclusive 0600 staging file, sync it and publish under an immutable name. On a trusted collector, call `etrace_minio.seal_device(output_path, base, audit_entries, native_path, host=..., boot=..., deployment=..., opaque=...)`. This matches each observed operation to the independently mapped MinIO audit and produces a server journal for `storage_capture.py`. The raw Go journal alone lacks the audit binding and cannot authorize an object hit.

Retain source journals alongside the replay window. Existing v1 facts contain storage_bio, storage_writeback and a digest of the page lineage. Individual page IDs and timestamps remain in the protected journal. The bridge can verify explicit callbacks only. A stock server requires deployment-specific RPC and backend call sites plus a kernel or storage observer that propagates the operation through page dirtying, BIO submission and completion. Neither the success of a file write nor an HTTP response supplies that mapping. Disable these call sites before rolling back the journal reader. Old readers reject the additional record types. Check hook losses and seal failures before publishing.
