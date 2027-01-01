# RDMA and 3FS evidence review

Use an isolated, authorized job. Only `run_send.py` launches a workload. The other checks read inventory or offline records. Keep all captures, original JSONL, sealed journals and Query exports in a private directory outside Git. Use a fresh job ID for every attempt.

## RDMA

On **each** endpoint collect a snapshot immediately before and after the isolated run. Replace the host ID, job and HCA with the values used by the SDK.

```sh
umask 077
python3 probe.py --host "$HOST_ID" --job "$JOB" --hca "$HCA" --port 1 >before.json
# Run the separately authorized, instrumented application.
python3 probe.py --host "$HOST_ID" --job "$JOB" --hca "$HCA" --port 1 >after.json
```

The probe requires Linux, a PCI-backed active port, readable counters and an accessible verbs character device. Software RDMA and ordinary Ethernet sockets cannot qualify. For a SEND or WRITE with immediate, follow the [two-end SDK contract](../../../sdk/rdma/README.md). Collect the local POST, COMPLETION and WAITER_RESUME on both endpoints and all three transport batches. Wait for actual application consumption. Query the REMOTE_CONSUME event.

```sh
python3 review.py rdma --job "$JOB" --query "$QUERY_EXPORT" \
  --probe source/before.json source/after.json --probe peer/before.json peer/after.json \
  --events source/verbs.jsonl --events peer/verbs.jsonl --events transfer.jsonl
```

Both endpoint lifetimes, peer receipt, receiver WR identity, CQE timestamps, directional counters and semantic Query edges must agree. Counters corroborate port activity. Shared traffic still requires independent operator review. One-sided ACKs and NCCL over Socket are outside this check.

### Isolated RC SEND

On each Linux host stage `sdk/framework`, `sdk/rdma` and the `fabric` directory under the private lab root. Install the existing C++20 SDK build prerequisites, librdmacm development headers and a synchronized chrony service. Build the SDK and probe in the lab root using the same compiler.

```sh
umask 077
make -C sdk/framework OUT="$PWD/adapter" rdma
"${CXX:-c++}" -std=c++20 -Wall -Wextra -Wpedantic -O2 -Isdk/rdma fabric/rc_send.cpp \
  -Ladapter -letrace-verbs -lrdmacm -libverbs -o fabric/rc_send
```

Use the [lab controller](../README.md) with both authenticated, pinned SSH sessions. Run from a private local evidence directory. Provide the two distinct RFC 1918 interface addresses in host order and an unused nonprivileged port. Use `--sender 1` and a new job for the return direction. Each session binds a single active HCA on port 1. An independent run is needed for each HCA.

```sh
python3 -B "$LAB_SRC/fabric/run_send.py" --job "$JOB" --hca "$HCA" \
  --ip "$HOST0_ADDR" "$HOST1_ADDR" --sender 0 --port "$CM_PORT"
```

The controller relays endpoint identities and the 175-byte receipt over SSH. A single 4 KiB payload travels over the RC connection. The receiver compares all bytes after a successful CQE. Both nodes capture local WR events through a private, credential-checked UNIX socket. Keep the control journal, stderr, SHA-256 manifests and archives, including the before and after clock readings. Hardware or clock preflight failures return 77 when their evidence is collected. Other control, transfer and retrieval failures return a nonzero status. The controller deadline is 75 seconds before teardown and archive retrieval.

`PAYLOAD_VERIFIED` covers the byte comparison and capture counts. Use [RDMA Query replay](../replay/README.md#双机-rdma) for the semantic check on both archives. For a separately deployed Query service, publish each original `transfer.jsonl` through the [trusted upload contract](../../../sdk/rdma/README.md#trusted-upload). Pass both `transfer.jsonl` and both `verbs.jsonl` paths to `review.py` using four `--events` arguments. The control-plane round trips affect the recorded intervals. This is a delivery and attribution check. It does not measure link latency, NCCL stalls or GPU impact.

### NCCL IB routes

For two-host Torch archives, enable NCCL INFO logs with INIT, NET and GRAPH details and use unmerged HCAs. Specify every requested port. Use `--width` for the GPU count per host. Archived `counters/<hca>-before.json` and `counters/<hca>-after.json` snapshots are checked automatically. Alternatively supply one `--probe BEFORE AFTER` pair for every host and port. The two sources must agree if both are present. Each probe pair requires matching boot IDs, PCI addresses, workload windows and positive transmit and receive counter deltas. eRDMA probes use the native `hw_tx_bytes_cnt` and `hw_rx_bytes_cnt` pair. Other providers use standard port data counters.

```sh
python3 -B "$LAB_SRC/fabric/nccl_routes.py" . --job "$JOB" --width 8 \
  --hca erdma_0:1 --hca erdma_1:1
```

`NCCL_IB_ROUTES_VERIFIED` requires matching per-rank workload PIDs, communicator lifetimes, IB connectors, peer channels and send QPs. Socket bootstrap is allowed. A Socket data connector, ambiguous mapping or incomplete journal fails the check. Without probe pairs only the logged routes are verified. This check cannot certify GPUDirect, exact bytes, remote consumption or a blocking duration.

## 3FS

Run the same before and after commands on the trainer with `--threefs "$CHECKPOINT_DIRECTORY"` in place of the HCA arguments. Use the actual 3FS filesystem and the [native client, server and trainer integration](../../../sdk/storage/native-capture.md). Record the physical hit with the 3FS RPC binding. Publish the sealed journals through the approved pipeline, and retain the exact per-host SDK FactBatch exports. Include the agent-enriched CUPTI event with its process and stream scope. Query the device kernel that depends on the joined future.

```sh
python3 review.py 3fs --job "$JOB" --query "$QUERY_EXPORT" --probe before.json after.json \
  --placement placement.json --source client "$HOST_ID" "$BOOT" client.journal \
  --source server "$SERVER" "$SERVER_BOOT" server.journal --source trainer "$HOST_ID" "$BOOT" trainer.journal \
  --events storage.jsonl --events cupti.jsonl
```

Use one sealed journal per authorized source, replay all target owners and supply the original placement history. The review reconstructs the batches, validates a successful hit, ACK, commit, joined future and training wait, and requires an explicit semantic edge to the bound CUDA kernel. A query targeting CHECKPOINT_WAIT can establish the host chain alone.

## Results

Input JSONL contains raw Events or FactBatch objects, one per line. The Query directory contains `report.json`, `edges0.json` and any later pages from the same immutable revision, exported by the existing [Query client](../replay/query.py). Limit the evidence to the selected job and omit repeated batches. The combined input budget is 128 MiB plus the separate 32 MiB native journal budget.

An unavailable probe or a CHECKPOINT_ONLY result exits 77. A missing or conflicting chain exits 1. EVIDENCE_VERIFIED exits zero for an internally consistent export. Every offline result sets `hardware_accepted=false`. File consistency cannot authenticate the source, prove hardware ownership or establish performance benefit. Keep the trusted capture provenance, clock calibration and deployment records together for physical acceptance.

Run the isolated contract regressions from the repository root with `python3 -m unittest discover -s test/ecs_gpu/fabric`.
