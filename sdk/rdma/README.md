# Two-end Verbs evidence

Build with `make -C sdk/framework rdma test-rdma` on Linux with C++20, nlohmann/json and libibverbs development headers. The test runs deterministic provider callbacks for RC send, receive, WRITE, WRITE with immediate, READ, rejected requests and invalid completions. Physical link selection and application acknowledgements require independent verification on the target hosts.

## Collection boundary

Each tracker borrows a fresh RC QP, its dedicated send CQ and a distinct dedicated receive CQ. Use one owner for all operations. Do not share either CQ with another QP, post via an SRQ, reuse outstanding WR IDs, use addresses as WR IDs, or interleave direct verbs calls with wrappers. Stop posting, drain the CQs and finish consumption before closing the tracker and releasing the QP. Recreate the tracker on reconnect, reset, process restart or fork. Rotate the connection epoch on either endpoint change.

1. Set `ETRACE_HOST_ID`, `ETRACE_JOB_ID`, `ETRACE_FACT_SOCKET` and a measured `ETRACE_CLOCK_ERROR_NS`. Open each local tracker with `etrace_qp_open(qp, port, lifetime)`. The tracker sends ordinary local WR records to the existing Agent socket.
2. After transitioning both QPs to RTS, get each `etrace_qp_endpoint`. Exchange the typed fields over the authenticated job control plane. Verify the peer host, job, QP identity and lifetime there. Call `etrace_qp_connect` on each side with a positive common epoch and an explicit declaration of exclusive CQs. It queries the real local state, port and destination QP. Verbs cannot independently prove CQ exclusivity. Use only after verifying ownership. Socket fallback and opaque NCCL traffic must bypass this path and remain transport-unverified.
3. Post receives using `etrace_post_recv`. For sends use `etrace_post_segment` with a single signaled WR and the corresponding transfer token, channel, segment and total byte count from the protocol. Host and transfer tokens are opaque ASCII letters, digits, dots, underscores or hyphens, up to 64 characters. Assign a fresh token to every retry. A nonzero fact sequence and receipt generation indicate an observed successful post. Exchange the receipt fields separately from the data, bound to the protocol message. Never copy a raw C struct over the wire.
4. Poll the initiator with `etrace_poll_send`. At the actual waiting application's resumption call `etrace_send_resume` with its receipt. On the receiving side use `etrace_poll_recv` with an array of generations as long as the WC array. Use only the first returned count of entries. Zero generation forbids a CQE proof.
5. Pass the independently decoded receiver-side message descriptor, matching sender receipt and the applicable proof to `etrace_remote_visible`. It returns a local visibility fact. Save its sequence until the application actually reads or acknowledges those bytes. Only then call `etrace_remote_consume` with that sequence. A second call for the same sequence fails. Both APIs return zero on success and an errno value on rejection. Posting and polling preserve the provider's return codes.

| Operation | Required receiver evidence |
| --- | --- |
| SEND | `ETRACE_RECV_CQE` with a matching successful receive generation and byte count. The application must bind that CQE to the decoded message. |
| WRITE with immediate | `ETRACE_IMMEDIATE_CQE` with a matching receive generation, byte count and `IBV_WC_WITH_IMM`. This adapter requires the immediate value to be the segment number in network byte order. |
| WRITE | `ETRACE_WRITE_ACK` with generation zero at the independent protocol visibility ACK. |
| READ | `ETRACE_READ_OBSERVED` with generation zero only if the peer independently observes the requester's protocol confirmation of the read result. The direction field records request initiation. A requester-side CQE alone is insufficient. |

## Trusted upload

For SEND and WRITE with immediate, `etrace_dispatch_recv` polls up to 256 CQEs per call. Supply caller-owned completion and result arrays of at least that length. The decoder reads the authenticated peer receipt and independently expected segment from the protocol. The synchronous consumer handles each successful completion even when evidence is missing. A zero consumer status certifies actual use of that payload. Queuing asynchronous work cannot certify consumption. In that case keep the explicit completion API. Check each `evidence_status` and `consumer_status` before exporting the visible and consumed records.

For a striped proxy step, register the profiler on each participating receive QP, use a separate sender receipt and transfer token per WR, and keep the same channel and step index. The resolver requires distinct WR generations, all stages for every WR and an exact byte sum across at most 16 claims. The existing single-WR protocol remains compatible.

The caller owns each `etrace_transport_fact`. Its JSON is a single local `FactBatch` of at most 4 KiB. Enqueue an owned copy for a separately authorized, bounded uploader. Preserve the bytes and batch ID on retry. Export each side independently through `etrace causality-push -config /etc/etrace/transport.yaml` using JSON on standard input, TLS and an `etrace-transport` grant scoped to that job and host. See [evidence grants](../../docs/evidence.md). Never give ordinary SDK processes the upload credential or forward unauthenticated application submissions. The SDK performs no remote I/O and never publishes a remote event through the local socket.

The trust boundary includes the protocol observer. It must verify that the sideband receipt, CQE and application confirmation describe the same message. Check all return codes, zero sequences, `etrace_qp_dropped` and the uploader's delivery counters. Each QP retains at most 16,384 outstanding sends, receives, unmatched receive proofs, pending consumptions and recent send confirmations per category. Exhaustion drops new evidence or expires the oldest confirmation. Too-old and repeated receipt sequences are rejected. A missing or failed observation leaves a gap. This collection cannot establish exhaustive coverage.

Roll back by draining the uploader, stopping the optional wrappers and revoking the transport grants. The original send-only API remains available.
