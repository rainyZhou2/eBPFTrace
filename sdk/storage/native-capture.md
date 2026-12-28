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
| Server | Invoke `issue` only for a real physical hit, with actual target, device, both generations, fragment, replica role and byte range. Use the server's own observed object tuple for object service. Record `dispatch` only at device dispatch and `complete` on terminal status. Sequential retries identify the prior failed I/O and measured backoff. The current bridge cannot combine dispatch timing with a retry link. |
| Server | Invoke `durable` only after the actual successful flush barrier of a buffered write. Record `ack` at protocol acknowledgement with all split I/O IDs where applicable. A cache hit alone supplies no device record. For merged I/O set the observed physical ID and call `merge` with the ordered list of contributing request attempts. |
| Client | Invoke `commit` with the actual successful winner set and ALL, ANY or QUORUM predicate. EC reads include decoder begin and end timestamps. Use `multipart` for a completed upload, with part number zero on the aggregate, metadata status, aggregate offset and exact length. |
| Trainer | Invoke `checkpoint` with the original job attempt, rank, step, checkpoint, shard and future generation. Invoke `join` only for a measured wait on that future. Leave detached work without a consumer. |

## Botocore integration

[etrace_s3.py](etrace_s3.py) registers and removes scoped Botocore GetObject and PutObject handlers. Install on a quiescent client with `with S3Observer(client, opaque) as observer:` around the original calls. The authorized mapping callback `opaque(kind, raw_value)` returns stable opaque tokens for endpoint, bucket, object, request and version. Use the same mapping service for independent server and placement observations. PutObject requires ContentLength. GetObject uses a full read or one exact closed byte range. Recorded time is the client API issue boundary. A response cannot establish application consumption or physical delivery.

After quiescing callers and leaving the context, check `observer.dropped` and call `observer.seal(path, placement, host=host, boot=boot, commit=independent_commit)`. Without an independent commit, omit the argument and the trainer's join. The client observer buffers at most 1,024 requests by default. Missing versions, retries, failed calls and malformed metadata prevent sealing. Use native hooks for multipart, retry order or service-specific completion. The offline test uses [Botocore 1.40.46](https://github.com/boto/botocore/blob/1.40.46/botocore/client.py) with Stubber.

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
