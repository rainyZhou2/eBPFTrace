# GPU and collective adapters

These optional Linux adapters run in the application. The agent receives one UTF-8 protobuf JSON `etrace.causality.v1.Event` per local UNIX datagram, up to 65,536 bytes. The standalone C SDK callback helpers remain available. They do not install CUDA or NCCL hooks.

When application-side adapters are not loaded, the agent's zero-intrusion host eBPF collectors still provide:
- **Off-CPU GPU/RDMA attribution**: `libcuda.so`, `libcudart.so`, `libnccl.so` and `libibverbs.so` uprobes track kernel launches, cross-stream `cuEventRecord -> cuStreamWaitEvent` propagation, `ibv_get_cq_event` / `ibv_reg_mr` `[rdma]` wait frames, NVIDIA hard-IRQ wakeups (`nv_post_event [nvidia]`) and CPython 3.10–3.13 mixed stacks (including `torch.compile` and Triton JIT frame normalization).
- **Linux kernel driver & fabric probes**: `nvidia_driver` (`nvidia_unlocked_ioctl`), `gpu_uvm` (UVM ioctl and replayable fault bottom-half) and `rdma_verbs` supply `OBSERVED` host-driver and fabric evidence without CUPTI or preload injection.

### Attaching to running applications

Attach before the first collective where possible. A successful non-null
`cuCtxGetCurrent`, `cuCtxSetCurrent` or `cuCtxPushCurrent` can establish a
process-local driver context for subsequent observations. Its lifetime starts
at the observation. Device reset fences these inferred lifetimes. Re-selecting
the current driver context preserves an in-flight NCCL submission. CUDA event
records inside the submission have independent return probes.

After a successful local event creation, the agent tracks an empty event
until its first successful record. Waiting on it carries no stream dependency.
This follows the [CUDA event contract](https://docs.nvidia.com/cuda/cuda-runtime-api/cuda_runtime_api/group__CUDART__EVENT.html).
Failed creates, unobserved lifetimes and interprocess creation flags cannot
establish that initial state. Destroying an event retires its binding.

The uprobe cannot recover launches from before attachment. Unknown contexts,
missing event records and invalidated mappings produce `gpu_identity_incomplete`.
Inspect the raw gap ranges and the `gpu_identity` reason on
`etrace_offcpu_bpf_drops`. A failed GPU map write also contributes to the
`gpu` pressure counter. These two counts can overlap. An archived identity
gap prevents claiming continuity even when the facts stream has zero delivery
loss. A host wait can still be measured without a launch association.

For a recorded run, start each SDK sender after its private socket advertises
membership tag 33 in `<socket>.capabilities`. The initial file may advertise an
empty contract during startup. Send global ranks and the exact group, epoch,
sequence namespace, sequence and attempt. For a physical NVIDIA device the
compact CUDA UUID and the corresponding lowercase, hyphenated `GPU-` UUID
are comparable. Host scope and device generation must still match. Keep
partition registrations distinct.

## Build

Use the existing C++20 toolchain with nlohmann/json 3.x and the matching NVIDIA headers and libraries. Use an independent output directory for each toolkit. The agent binary has no new CUDA dependency.

```sh
make -C sdk/framework cupti CUDA_HOME=/usr/local/cuda CUPTI_HOME=/usr/local/cuda/extras/CUPTI
make -C sdk/framework nccl NCCL_HEADERS=/opt/nccl-src/ext-profiler/example
make -C sdk/framework rdma test-rdma
make -C sdk/framework test NCCL_HEADERS=/opt/nccl-src/ext-profiler/example
PYTHONPATH=sdk/framework python3 -m unittest discover -s test/sdk
```

`CUPTI_LIB` can point at a versioned shared object. `CUPTI_HOME` must contain `include/cupti.h`. If headers are outside standard search paths, export `CPPFLAGS` before invoking Make. Obtain dependencies from your approved build image or package mirror. CUDA redistributable licenses apply separately. No vendor source is bundled.

| Path | Validated build inputs | Coverage boundary |
| --- | --- | --- |
| CUPTI | [Activity API](https://docs.nvidia.com/cupti/api/group__CUPTI__ACTIVITY__API.html) 12.8 ABI 26 and 13.0 ABI 130001 | Runtime version must match headers. Incompatible versions fail before registration. |
| NCCL | [NCCL 2.29.3-1 profiler headers](https://github.com/NVIDIA/nccl/tree/v2.29.3-1/ext-profiler/example/nccl) at commit `25368a7f78bae866f29e46938af94fa586c84484` | Exports `ncclProfiler_v5`. Collectives and P2P only. |
| RDMA | libibverbs-dev 56.1 | Explicit wrappers for a dedicated send CQ. |
| Framework | Python 3.10+, no PyTorch dependency for the sender | [PyTorch Flight Recorder](https://docs.pytorch.org/tutorials/unstable/flight_recorder_tutorial.html) dictionaries and in-process snapshots. The private snapshot interface is version-dependent. |

The native test target includes `test-nccl` and `test-coverage`. It requires Python 3.10+ to create rank registrations and independently verify emitted activity records. Tests use the vendor header layouts and simulated boundary records. Runtime hardware acceptance is separate. Regenerate the C++ and Python phase tables with `python3 sdk/framework/generate_phases.py` or check them with `--check`. Generation requires protoc and the Python protobuf package. Neither is required in the workload.

For mixed fleets, build each adapter with its matching `CUDA_HOME` and a separate absolute `OUT` directory. Keep the matching shared libraries on the loader path. Before CUDA initialization, call

```python
from etrace_process_group import ActivitySession

session = ActivitySession.for_visible_devices({
    "12.8": "/opt/etrace/12.8/libetrace-cupti.so",
    "13.0": "/opt/etrace/13.0/libetrace-cupti.so",
})
```

Enter this session once per process. The isolated driver probe has a ten-second timeout. All visible devices must support compute capability 7.5 or higher and the driver must report at least 13000 to select 13.0. A V100 in the visible set requires 12.8 with driver API 12080 or newer. See the [CUDA architecture support history](https://docs.nvidia.com/cuda/archive/13.4.3/pdf/CUDA_Features_Archive.pdf#page=30). The runtime ABI is checked before registration. A failed probe, missing compatible adapter or mismatched runtime stops selection. Do not inject a second subscriber or switch toolkits in a running process.

For `benchmark/nccl/acceptance.py --mode device`, set `ETRACE_CUPTI_LIBRARY_12_8` and/or `ETRACE_CUPTI_LIBRARY_13_0` to enable this selection. The explicit single-library mode still uses `ETRACE_CUPTI_LIBRARY`. To roll back, remove the versioned settings and start a new process with the validated explicit library. Check the shutdown reason and drop counter. A successful subscription alone cannot establish activity support.

On an isolated GPU runner, check registration, CUDA Runtime copy correlation and shutdown once per toolkit with the matching library and runtime on the loader path. CUDA 12.8 collects CUDA events through synchronization activities. CUDA 13.0 enables them explicitly.

```sh
ETRACE_TEST_GPU=1 ETRACE_TEST_LIBRARY="$PWD/bin/sdk/libetrace-cupti.so" \
    PYTHONPATH=sdk/framework python3 -m unittest discover -s test/sdk -p test_session.py
```

## Configure and run

Use [agent.yaml](../configs/causality/agent.yaml) or [sdk-agent.yaml](../configs/causality/sdk-agent.yaml). Use an agent-owned private directory with a short absolute socket path. Static SDK sockets expect the Agent UID. [Fleet sessions](fleet.md) pin one host PID and UID and grant socket write access to that process group. Restrict this trust domain to one job attempt. Run the Agent in the host PID namespace. Workloads may run in nested PID namespaces. The Agent resolves each datagram's kernel credentials against a live pidfd and host procfs. It writes `execution_scope` with the boot ID, host and namespace TGIDs, PID namespace inode, process birth generation and available device, parent GPU, context and stream identities. A thread join also requires the host task's innermost NSpid and start time. An unresolved task remains partial. Producers may not supply their own `execution_scope`. The peer cache holds 256 processes and scans up to 4,096 threads per unmapped task. An optional `ETRACE_HOST_ID` must match the agent. Leaving it unset lets the agent fill host scope.

```sh
export ETRACE_FACT_SOCKET=/run/etrace/attempt-17/events.sock
export ETRACE_JOB_ID=attempt-17
export ETRACE_MEMBERSHIP_EPOCH=1
export ETRACE_CLOCK_ERROR_NS="${MEASURED_CLOCK_BOUND_NS:?set a measured bound}"
export CUDA_INJECTION64_PATH="$PWD/bin/sdk/libetrace-cupti.so"
export NCCL_PROFILER_PLUGIN="$PWD/bin/sdk/libnccl-profiler-etrace.so"
export PYTHONPATH="$PWD/sdk/framework${PYTHONPATH:+:$PYTHONPATH}"
```

The clock bound must cover host synchronization error and GPU timestamp interpolation. Before enabling activities the adapter checks that `cuptiGetTimestamp` falls between two Unix nanosecond readings. It keeps the native clock when this check succeeds and registers a Unix timestamp callback otherwise. The [CUPTI Activity API](https://docs.nvidia.com/cupti/13.0.0/api/group__CUPTI__ACTIVITY__API.html) uses real time by default on native Linux and performs its own device-to-host timestamp interpolation. Framework marker discovery adds an uncertainty interval covering time since the last negative query or submission. Sessions use clock epoch 1. After a clock step, discard the affected window and restart with a new attempt. Configure a fresh membership epoch for every communicator restart or resize. Never reuse the same attempt, group, epoch, namespace and sequence for different operations.

The adapters read the Agent's `<socket>.capabilities` file at startup. Set `ETRACE_CAPABILITIES_FILE` for a different absolute path. The ordinary socket advertises membership support (tag 33), while the trusted socket advertises coverage (tag 32). Point `ETRACE_COVERAGE_CAPABILITIES_FILE` at the trusted socket's capability file for the CUPTI adapter. No credentials are stored in these files. Unreadable, incompatible or unsafe files select legacy observation mode. Restart adapters after changing the negotiated contract. SDK configuration files must be regular files owned by the user or root, with no group or other write permissions.

### Stream receipts

An ordinary job socket can advertise `stream_receipts: 1`. The asynchronous native publisher and Python `EventSender` then use `ETRACE/1 ` control datagrams alongside event JSON. Each source has a first and last sequence, a cumulative sent and drop count, a monotonic pulse number, a watermark and a close flag. Producers send a heartbeat every five seconds and attempt a final receipt after draining. Python opens each provider on its first attempt. Call `close()` or use its context manager.

The Agent tracks up to 1,024 sources per socket. It emits a sequence gap when an announced watermark exceeds the last accepted sequence. A missing open, 15 seconds of silence or shutdown without closure leaves an unknown boundary. Gap timestamps describe detection time. Only a valid empty open and close pair counts as a closed empty transport stream. That result says nothing about activity outside the registered stream. If every datagram is lost or the sender starts before negotiation, the receiver lacks proof of coverage. Restart adapters after binding. Synchronous verbs and the independent trusted coverage channel retain their own protocols.

### CUPTI

Use `ActivitySession` in Python or call `etrace_activity_start` before CUDA initialization in C/C++. Alternatively set `CUDA_INJECTION64_PATH` to the absolute shared object path for driver injection. Choose one startup mechanism. There is no attach to an already running process. Start one session per process after fork and keep the adapter loaded until exit. On registration failure or another CUPTI subscriber, retain the host probes. Inspect stderr for ABI, availability, conflict, shutdown and dropped-record diagnostics.

For device duration measurements only, use `ActivitySession.for_visible_devices(adapters, timing_only=True)`, `ActivitySession(library, timing_only=True)` or `etrace_activity_start_timing_v1()`. Configure the same event sink and device catalog. Unset `ETRACE_COVERAGE_RECEIPT` before starting this dedicated process. The adapter rejects an incompatible request, including an empty receipt variable. An older library without this entry point cannot start a timing session.

Timing sessions record concurrent kernels, memory copies, peer copies and memory sets. They retain device identities and delivery receipts. Check for gaps and drops at shutdown. The resource `cuda_capture_mode` has value `timing_v1`. The actor `cuda_timing_stream` carries an unverified generation. The session omits host API events, stream lifecycle and order, synchronization, external correlations, UVM and device coverage certificates. A local correlation ID alone cannot establish dependencies, device idle time or exposed waits. Use the default session in a fresh process for causal investigation or to roll back.

Driver and Runtime API calls and kernel, memcpy and graph records share process-session correlation IDs. One command can produce multiple activities. Driver and Runtime `EventRecord*` and `StreamWaitEvent*` callbacks emit ordered `CUDA_EVENT_COMPLETE` and `CUDA_EVENT_GATE` synchronization milestones (`R-CUDA-02/1` and `R-CUDA-05/1`); when `cudaEventDisableTiming` yields zero device timestamps on `CUPTI_ACTIVITY_KIND_CUDA_EVENT`, completion is resolved from the recorded stream prefix's observed GPU activity end time. When `CUDA_INJECTION64_PATH` and `NCCL_PROFILER_PLUGIN` are loaded together without application code changes, `libnccl-profiler-etrace.so` automatically discovers `libetrace-cupti.so` in-process, opens CUPTI `CUSTOM1` correlation scopes around NCCL group/collective/P2P launches (`cuda_nccl_kernel` → `R-CUDA-04/1` → `DEVICE_READY`), and populates `gpu_device` UUIDs on NCCL collective events. Legacy `DeviceStall` intervals only identify candidates. To measure an exposed wait, follow the independent coverage procedure below. A kernel named `cuda_nccl_kernel` alone cannot establish a stall. Zero timestamps without a completed stream prefix yield a gap. Records with no device UUID do not acquire an invented global device identity. Graph launches use their correlation IDs. Internal graph edges and private driver symbols are unavailable. CUPTI delivery order cannot establish stream command sequence. The separate `CudaSemanticsSource` accepts ordered records from a caller that knows stream lifetime and enqueue order. Its timestamps are host monotonic nanoseconds. Supply a device completion timestamp to `record_event` only when observed. Use a fresh source per process incarnation and increase the stream generation after destruction. Call `stop` after producers stop and keep the sink alive through the call.

The session owns sixteen 256 KiB buffers and a 16,384-record asynchronous queue per process. The completion callback clears pooled buffers before reuse so CUPTI can skip clearing them on the requesting thread. The session restores the prior buffer initialization setting on shutdown. The stream tracker reuses the oldest hash table node when its enqueue or event index reaches 65,536 entries. Eviction of an unresolved enqueue or a pending marker increments the loss count. Check the drop counter and sequence gaps under the intended load. The worker serializes records, performs nonblocking sends and tracks backpressure. External-correlation storage is capped at 65,536 mappings. The optional `ActivitySession.prerequisite()` scope uses CUPTI CUSTOM2. Wrap only the preceding command that actually produces the collective input. Never wrap the collective itself.

After CUDA driver initialization call `etrace_activity_enable_uvm(seconds)` or `session.enable_uvm(seconds)` once, for 1–300 seconds. Unsupported configurations leave the ordinary activity path running. The adapter observes this process's GPU fault handling, HtoD/DtoH/DtoD migrations and throttling intervals. It omits virtual addresses, memory contents and invalid stream IDs. A fault interval ends at replay submission. Neither replay completion nor whole-device idle time is inferred. Private kernel driver hooks, GPU PM samples and warp-stall attribution are outside this adapter.

Synchronize application-owned work before the final flush. `etrace_activity_flush` asks CUPTI to deliver complete records. `etrace_activity_stop` disables collection, force-flushes remaining buffers and drains the worker. Check the return code and `etrace_activity_dropped()`. A lost last datagram cannot be detected by the receiver from a subsequent sequence number.

### Independent coverage verification

Use one independently registered device activity stream per exclusive device or MIG partition, process incarnation and capture interval. Set `ETRACE_DEVICE_MAP_FILE` to an absolute JSON inventory path on the workload. UUIDs are lowercase hexadecimal CUDA UUIDs without separators. The launcher supplies the current device generations and fresh source IDs. Bump the partition generation when reconfiguring MIG. Omit both physical fields on an unpartitioned device. The following inventory shows the format for one partition.

```json
{"job_id":"attempt-17","host_id":"node-0","devices":[
  {"uuid":"22222222222222222222222222222222","generation":3,
   "physical_uuid":"11111111111111111111111111111111","physical_generation":9,
   "source":"device-a-session-17","epoch":4}
]}
```

Set `ETRACE_HOST_ID` to the inventory host. Missing generations leave UUID-only device identities partial. The CUPTI device record must agree with both UUIDs. For identity mapping only, omit `source` and `epoch`. For collection, set `ETRACE_COVERAGE_RECEIPT` to a fresh absolute path under a private workload-owned directory. The encoder assigns contiguous per-device sequences to GPU activities, while host API events and context synchronization keep a separate sequence. The optional `etrace_activity_communication_progress` API accepts only actual measured intervals from a protocol instrument in CUPTI's Unix clock, with CUPTI device and context IDs. A proxy callback, host duration or kernel name cannot supply these intervals.

During collection the writer sends a per-device `coverage_heartbeat` on the ordinary CUPTI stream through the Agent and refreshes `<ETRACE_COVERAGE_RECEIPT>.heartbeat` on a five-second cadence even when idle. Inspect `observed_ns`, source, epoch, counts, losses and the device watermark for liveness. A stale file may survive a crash. An `OPEN` heartbeat cannot certify coverage. The terminal receipt is published atomically without overwriting an existing file. Allocate a new path for every session.

Stop after all producers quiesce. The encoder writes a bounded receipt at shutdown containing the producer counter range, raw activity summaries and successful application context synchronization EventIds. Every observed context needs a successful sync. The earliest of their latest observed completions is the watermark. A forced flush cannot advance it. No extra synchronization is inserted. The receipt covers at most 50,000 activities and 4,096 contexts per process. Incomplete timestamps, unknown contexts, ambiguous cross-device copies or source loss prevent a complete proof. Keep unclassified graph or UVM records for investigation. An empty or missing receipt leaves coverage unknown. A successful device reset or context destroy ends the source generation because the CUPTI API record cannot identify every affected stream. Restart with fresh registrations. The independent host probes remain available.

Run the independent verifier in the process pinned by `trusted_stall_pid`, using a policy from the resource owner and a captured export from durable storage. Restrict access to this process and its policy and protocol inputs. A source's own copy of the activity stream is insufficient. Call `etrace_device_coverage.attest(policy, receipt, captured, blocked)` for one registration and publish the returned events using `TrustedStallPublisher`. Keep the trusted process alive while the Agent consumes its datagrams. The equivalent command for an already pinned verifier is

```sh
python3 sdk/framework/etrace_device_coverage.py --socket /run/etrace/trusted.sock \
    --input /run/etrace/captured.json --policy /run/etrace/owner-policy.json \
    --receipt /run/etrace/session-17.json --protocol /run/etrace/protocol.json
```

- `--policy` specifies `job_id`, `host_id`, `source`, `epoch`, a unique `attestor`, `exclusive: true`, the exact independently known `contexts` array of CUPTI IDs, and `device` and `physical_device` as ProtoJSON Identity objects. Their opaque IDs encode the ASCII UUID in Base64. Use the same identity for both fields on a full GPU. Configure the corresponding [Worker registration](evidence.md).
- `--input` contains `{"events":[...]}` with snake_case Event fields, including the dedicated stream, the referenced context completion events and the relevant collective phases. The verifier checks bindings, contiguous sequence range, counts, raw times and activity kinds. The Worker independently verifies the digest against its own window.
- The optional `--protocol` input contains `{"intervals":[...]}` from the trusted protocol instrument. Each interval needs `kind` equal to `PROTOCOL_BLOCKED`, a unique `evidence_id`, `device`, measured `begin` and `end` ClockStamps in calibrated Unix time, and `upstream_phase` and `blocked_phase` EventId references to the actual peer readiness and local completion. Without this input the verifier emits manifests only. Opaque NCCL kernel overlaps still prevent a verified lower bound.
- Confirm that both manifests and all referenced events reached the same revision. Successful local socket writes only indicate enqueue. For rollback, stop the verifier, unset the receipt and inventory paths, and restart the workload with a fresh source identity.

**Native NCCL wait witnesses**

Use extended `etrace-nccl` v5 proxy phases for AllReduce, AllGather or ReduceScatter. Include both ranks' persisted CUPTI records, process scopes, READY callbacks and the local COMPLETE callback. Keep each GPU's registrations and independently verified manifests in the same solve window. A single host-scoped `cuda_external` must identify exactly one READY and one NCCL kernel. The verifier rejects fused or reused tokens. The Worker also checks both kernel owners, sealed streams, liveness and generation boundaries.

The protocol observer must directly measure a stall on every participating channel. Ordinary NCCL debug logs, a proxy callback, a late kernel start and a period with no reported progress cannot supply this observation. Leave the protocol input empty when the instrument is unavailable. For a native interval, add the following fields to the measured interval above.

| Field | Contract |
| --- | --- |
| `local_ready`, `local_kernel`, `peer_kernel` | Event IDs in the captured export. The local kernel belongs to the registered activity stream. |
| `observer`, `sealed`, `sampled`, `dropped` | Independent observer identity, true, false and zero respectively. |
| `channels` | One row per physical channel in the local kernel, with `channel` (ID 0–63), `peer_rank`, `begin` and `end`. IDs may be sparse. Every channel's conservative blocked interval must contain the full claimed interval in the same clock epoch. |

For a collective with a positive declared `nChannels`, the extended plugin records a single `nccl_kernel_channels` resource on DEVICE_COMPLETE once that many distinct KernelCh callbacks have finished. Its scope is the host ID, its generation is the membership epoch, and its opaque ID encodes the ASCII bytes `v1:<mask>` as ProtoJSON Base64. The mask is 16 lowercase hexadecimal digits. Bit *i* represents physical channel *i*, so channels 1 and 63 yield `8000000000000002`. Duplicate or out-of-range callbacks and count mismatches cause a `nccl_kernel_channels_incomplete` gap. Pending channels can arrive after the host stops the task, so missing callbacks are reported at communicator shutdown. An unknown count leaves the marker absent. The verifier requires the exact local mask, in addition to the independently pinned count. This marker establishes participation only.

The independent owner policy supplies `nccl_witnesses[evidence_id]` with `observer`, `channels` (the expected count) and `sha256`. Pin the digest over a JSON object containing `job_id`, `source`, integer `epoch`, `observation` (the full interval) and `records` (the exact five exported objects in order of upstream READY, local COMPLETE, local READY, local kernel and peer kernel). Use Python `json.dumps(body, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False).encode()` with no trailing newline. Preserve original numeric and string representations. Store the sealed observer file, pinned policy, captured events and Query responses together under restricted access. The digest provides integrity relative to the policy. Authenticity depends on the independently provisioned policy and the trusted publisher and collector credentials.

The publisher records the digest as `nccl-wait-v2:<mask>:<sha256>` and those five IDs in `blocker_refs`. Both the observed channel rows and the plugin marker are covered by the digest. The Worker checks the local mask and ordered bindings and retains both closure proofs. Only the certified part of the specific kernel can contribute to exposure. Concurrent unresolved communication and incomplete frames keep the assessment partial. The resulting interval measures exposed device waiting. A separate controlled training experiment is required for any throughput claim.

Roll out the Worker first, then upgrade the profiler and verifier together for new jobs. Earlier `nccl-wait-v1:<sha256>` evidence remains replayable with its original unmarked completion. New native witnesses require v2. If the marker or observer is unavailable, omit the protocol input and publish coverage manifests only. To roll back, stop sending native intervals, drain the affected jobs and retain their original evidence for replay.

**Offline replay with reader-supplied registrations**

An operator who has independently checked device ownership, attestor identity and the archive contents can pin the exact archive and source registrations. Keep the policy digest in a trusted channel separate from the capture. A hash supplied by the capture producer cannot authenticate ownership. Use the same trust boundary for the protocol observer and the persisted receiver counters as for live verification.

```sh
etrace analyze --input capture.etrace --derive --target completion.json \
  --device-policy registrations.json --device-policy-sha256 "$PINNED_SHA256"
```

The policy is a JSON object containing `schema` set to `etrace.device-policy/v1`, `tenant`, `job_id`, the exact `archive_id` from `etrace inspect` and a `sources` array. Each of the 1–256 entries contains `host`, `device`, `generation`, `source`, `epoch`, `attestor` and 1–256 unique positive integer `contexts`. Use the decoded device identifier. Optional fields are `heartbeat_ttl_ns`, the pair `physical_device` and `physical_generation`, `sharing`, and the paired ownership bounds `owner_begin_ns` and `owner_end_ns`. Use canonical positive decimal strings for generations, epoch and nanoseconds. The job applies to all entries.

Archive policies alone grant no authority. Missing sources, archive gaps and truncated slices withhold the device registrations. A missing heartbeat, missing protocol blocker or unresolved coverage keeps whole-window GPU impact unknown. The report preserves `provenance_verified=false` and records the supplied `device_policy_sha256`. Where verified, `peer_gpu_impact_ns` and `peer_gpu_impact_upper_ns` bound exposed wait after subtracting overlapping work. The corresponding partition fields remain separate. These durations do not establish recoverable training time. Omit both policy flags to return to untrusted replay.

For shared GPUs, register every independently inventoried client in the Graph Worker's `device_sources` and attest each stream separately. Choose `sharing: mps` for MPS or `sharing: shared` for other shared contexts. Use the same value with `exclusive: false` in each attestor policy. A trusted inventory must include all clients and any MPS server work. A client cannot certify the whole card by itself. For instance, two clients with independently named CUPTI contexts may use

```yaml
device_sources:
  - {job: attempt-17, host: node-0, device: "22222222222222222222222222222222", generation: 3,
     source: client-a, epoch: 4, attestor: proof-a, sharing: mps, contexts: [22], heartbeat_ttl_ns: 15000000000}
  - {job: attempt-17, host: node-0, device: "22222222222222222222222222222222", generation: 3,
     source: client-b, epoch: 4, attestor: proof-b, sharing: mps, contexts: [22], heartbeat_ttl_ns: 15000000000}
```

Use at most 256 context references per attested stream and keep the encoded packet within 65,536 bytes. Every client needs a matching process and context completion, complete manifests and loss-free coverage of the candidate. A positive `heartbeat_ttl_ns` bounds all gaps from opening to closure, including clock uncertainty. The default is 15 seconds. A zero TTL is invalid for a new Worker configuration. The Worker can read pre-revision, independently sealed windows shorter than the default TTL without a heartbeat. A revision 1 manifest always requires a positive heartbeat, including when its activity count is zero. Missing evidence leaves the full-window scalar absent. The Worker subtracts the union of all clients' possible work to obtain the guaranteed minimum and guaranteed work for the maximum. The report exposes both bounds on each claim. Device totals are de-duplicated per generation. Physical GPU·ns use `peer_gpu_impact_ns` and `peer_gpu_impact_upper_ns`. MIG partition·ns use the two corresponding `peer_partition_impact` fields separately.

### Attesting changes of ownership

A shared GPU requires an independent allocator journal. The allocator must record the complete initial set, including the MPS server when applicable, and every attachment and retirement. Sampling a process list can miss short-lived users. The verifier supports at most 256 changes, 256 distinct owner streams, 256 context references per stream and 50,000 input events.

Use one policy for each device and job window. Provide `tenant`, `job_id`, `host_id`, `host_boot_id`, `device`, `physical_device`, `sharing`, `inventory_epoch`, `begin_ns`, `end_ns`, `heartbeat_ttl_ns` and, when providing blocked intervals, `protocol_source`. The device identities use the same format as an exclusive policy.

* Offline verification uses `--inventory /run/etrace/owners.json` plus a policy `inventory_sha256` pinned by the resource administrator. Compute the digest with `etrace_allocator.inventory_digest`. Version 1 contiguous frames remain readable.
* Live verification uses `--allocator`. Set `allocator_peer` in the policy to an object with `socket` (absolute Unix stream path), `uid`, `pid` and `process_generation` (Linux start ticks converted to nanoseconds). The verifier checks kernel peer credentials, boot and process generation before requesting a snapshot. An additional policy digest, when present, must also match. The allocator must expose the read-only journal operation described below.

Each message consists of a four-byte unsigned big-endian length followed by a UTF-8 JSON object. The client sends `operation=read_owner_journal`, `version=2`, a random `nonce` and the policy's tenant, job, host, boot, device pair, sharing mode, epoch and time bounds. The server echoes the nonce and returns an `inventory` object. The response limit is 8 MiB and the exchange deadline is two seconds. The server must authorize its local client before returning inventory data. Protect both socket directories and limit access to the verifier.

Version 2 inventory fields include the matching tenant, host, boot, device pair, sharing mode and inventory epoch plus `sealed=true`, `sampled=false`, `dropped=0`, `clock_error_ns`, `watermark_ns`, `first_seq`, `last_seq` and `changes`. Use Unix nanoseconds. Each change has `sequence`, `at_ns`, `complete=true` and the resulting `owner_count`. The first record supplies a `snapshot` array. Later records supply `attach` and `detach` arrays. A release names the exact `host_tgid` and `process_generation`. The snapshot and attachment rows contain these fields plus `namespace_tgid`, `pid_namespace`, `source`, `session`, `attestor`, `epoch`, `contexts`, `role` (client or server), `job_id` and `capture_job_id`. The capture must already be authorized for the selected job. The verifier rejects discontinuous journals, ambiguous identities and reused source sessions.

```sh
python3 sdk/framework/etrace_device_coverage.py --allocator --device-sources \
    --policy /run/etrace/owners-policy.json --input /run/etrace/captured.json \
    --receipt /run/etrace/receipts.json
```

Review the generated `device_sources` fragment and deploy it to the Worker before replacing `--device-sources` with `--socket /run/etrace/trusted.sock` on the pinned verifier. Use the same immutable allocator snapshot for both operations. The generated attestor IDs bind the inventory, requested lifetime, TTL and expected process and session. The Worker records `owner_begin_ns` and `owner_end_ns` with the solver policy. At joins and departures the clock uncertainty expands the interval needing evidence. The Worker removes any part outside a stream's sealed coverage. A missing client seal blocks only that client's required interval when the ownership schedule is known. Roll back the verifier and Worker configuration together, retire the source IDs and keep the prior snapshots for replay.

For automatic registration set the Worker's top-level `device_inventory_dir` to an absolute private directory shared with the independent verifier. All replicas need the same UID and a filesystem with cross-host advisory locking, atomic rename and directory fsync. Use mode 0700 on the directory. Keep it separate from all SDK-writable locations. Pass `--inventory-dir` to the verifier with either a pinned inventory or `--allocator`. A revision selects only registrations published by its input cutoff and freezes the resulting source list in the replay policy. Keep static registrations disjoint. Conflicting intervals for one host and device reject publication. Use fresh source identities after a change of owner.

For continuous intake, run the registered verifier PID with a second private directory.

```sh
python3 sdk/framework/etrace_device_coverage.py --follow /var/lib/etrace/frames \
    --inventory-dir /var/lib/etrace/registrations --socket /run/etrace/trusted.sock --allocator
```

An independent operator writes one immutable JSON object per window with `policy`, `receipts`, `events` and optional `intervals`. With file-based ownership omit `--allocator` and supply `inventory` and a policy that pins its digest. Name the file with the lowercase SHA-256 of compact sorted JSON as returned by `etrace_allocator.inventory_digest`, followed by `.json`. Publish by atomic rename. Only trusted operators may write frames or set allocator peer identities. The verifier rechecks ownership on each frame. A `.sent` suffix records submission to the Agent socket. Check Agent persistence separately. Malformed frames stop the reader and remain in place for investigation. Transport errors have six bounded attempts. Archive sent frames before the directory reaches 4,096 entries. Rotate each job journal before 4,096 registrations or 8 MiB, keeping all windows needed by pending revisions. Each solver window admits up to 256 sources. To roll back, drain pending revisions, stop the reader and restore static registrations before clearing `device_inventory_dir`.

An exclusive source may supply up to 64 disjoint receipts in one submission. Sequence ranges remain contiguous, Agent counters are cumulative, and each protocol interval must fit a single measured watermark. Independent seals let the Worker preserve verified portions across a localized provider loss. A final heartbeat with a watermark is mandatory even for a short window.

A terminal CUPTI pulse follows queue draining. All pulses require Agent receive and persistence counts. The final persisted count must catch up with the producer receipt. A provider watermark may be absent before the first natural completion. Once present it must remain monotone. Delivery and heartbeat gaps with trustworthy bounds remove only their affected subintervals. An unexplained sequence hole or digest mismatch prevents proof for that stream. During a partial window, inspect `EXPOSED` and `UNVERIFIED` intervals and the lower bound of the partial claim. The full-window total remains absent.

`verified_classes` reports independently proven activity classes. The Worker can return `overlapped_compute_ns` and `overlapped_copy_ns` independently. The `etrace_coverage_windows_total` counter also distinguishes `cpu_scheduler` and `storage_request` source windows. The corresponding `etrace_coverage_observed_seconds_total` counter accumulates the union of their observed, clock-bounded spans per source and diagnosis. These classes remain at most partial without independent closure.

### Workload CUDA bindings

For a workload boundary tied to a known stream, wrap the synchronous callback in `with callbacks.cuda_scope(device_uuid=uuid, session=session, context=context, stream=stream, generation=generation, valid_from_ns=start, valid_until_ns=stop)`. Use the registered device UUID, the CUPTI session ID, context and stream IDs, stream generation and verified half-open lifetime. A nested scope restores its predecessor on exit. A callback outside that lifetime reports a gap. Keep supplying the explicit `boundary_ref` to the completed activity. The Worker checks process and namespace identity, stream generation, context, device and lifecycle before binding. Historical callbacks without these identities cannot acquire a scoped GPU edge through host or timestamp equality alone.

### NCCL and PyTorch

NCCL v5 uses the communicator hash from the NCCL initialization callback and communicator-local ranks. [NCCL increments a separate sequence per collective function](https://github.com/NVIDIA/nccl/blob/v2.29.3-1/src/plugin/profiler.cc#L432-L468). The adapter therefore assigns a function-specific namespace. P2P uses a peer-pair namespace and direction-specific counters. Task callbacks identify host arrival and enqueue. The [profiler](../sdk/nccl/plugin.cpp) emits `DEVICE_READY`, `TRANSFER` and `DEVICE_COMPLETE` when corresponding kernel-channel and proxy evidence is present. These observations retain discovery uncertainty bounded by task submission and callback times. Exact GPU timestamps require independent device evidence. See the [callback tests](../test/sdk/nccl_test.cpp) and [capability table](capabilities.md). With an extended contract, receive steps retain peer, channel and segment. One communicator owns 256 pending handles and a bounded 4,096-record queue. Slot exhaustion reports a gap and suppresses complete phase claims. On a two-P100 NCCL 2.29.3 run, Broadcast produced API callbacks but no collective task callbacks. Check independent workload or host probe counts before interpreting missing task records.

`ProcessGroupTrace` wraps explicit NCCL all-reduce, broadcast, reduce, all-gather-into-tensor, reduce-scatter-tensor and point-to-point calls. Each accepts `attempt`, `channel` and `segment`. Alternatively provide `invocation_metadata(name, sequence)` at construction to extract the current scheduler identity from a dictionary. Flight Recorder accepts those fields and the `retry_generation` alias. Conflicting generations and segments without channels are rejected. Independently submitted shards use separate sequence namespaces. When a synchronous submission fails, the wrapper advances the retry generation on the next matching invocation. Supply explicit metadata for asynchronous failures and transports that do not expose a channel or segment. Use the same process-group UUID and global rank membership on all participants. Poll the returned observation from the submitting thread. Device readiness and completion require successful CUDA marker queries. For paired send/receive use a dedicated ordered channel with exactly one send and one receive per supplied sequence. The shared transfer identity is derived from the operation's group, epoch, endpoints and sequence. Ordinary all-reduce carries no transfer binding. A slow arrival alone cannot prove a peer dependency.

`EventSender.capture(membership_epoch=...)` reads the current Flight Recorder. Set `TORCH_NCCL_TRACE_BUFFER_SIZE` before PyTorch initialization. For an existing trusted decoded dictionary, use `emit_dump(dump, rank=..., membership_epoch=...)`. The file interface accepts no pickle bytes. On older PyTorch versions the in-process fallback deserializes only freshly produced runtime bytes. Unsupported operations, multiple input tensors, absent membership, missing roots and invalid timestamps are counted in `sender.invalid`. Monitor `sender.dropped` separately. Framework, Flight Recorder and NCCL sequences have independent namespaces. One sender assigns a separate source instance and contiguous event sequence to each provider. Its public `sequence` counter still counts attempts across providers.

To trace a trusted framework-to-profiler call, prepare matching global and local membership registrations even for small groups. For the process binding use the Agent's process identity with opaque ID `<boot-id>:<host-tgid>` encoded as ProtoJSON bytes and generation equal to Linux task start ticks converted to nanoseconds. Pin the two 64-character lowercase digest strings, decoded from the registration files' Base64, in the Worker's `trusted_memberships`. Supply `nccl_profiler` to `ProcessGroupTrace` as the absolute path of the already loaded profiler. The same-thread call token must appear on exactly two host arrivals. The Worker checks both mapping digests, device, process generation, operation, rank conversion, dtype, count and attempt. Dispatch onto another thread, duplicate backend calls and untrusted snapshots leave the bridge unproven. Clearing `trusted_memberships` disables new bridges.

For independently ordered point-to-point streams pass `channel`, `segment` and `attempt` on both sides of `point_to_point`. The logical operation key remains distinct from the physical channels recorded by NCCL proxy callbacks. A protocol instrument with directly observed progress can pass `measured_service=(begin_ns, end_ns)` to `EventSender.emit` on a successful transfer or completion with a registered device. Use a single contiguous Unix-nanosecond interval. A private per-operation resource binds the emitted service slice to its parent. Replay requires exact timestamps and the verified dependency.

### Large groups

Keep the existing inline format through 4,096 members. Above this threshold, prepare one authorized rendezvous snapshot per group and epoch. The JSON input includes `job_id`, `group_uuid`, `epoch`, `rank_space` and `mappings` matching the [RankBinding schema](../api/proto/causality/v1/events.proto). Use `RANK_LOCAL` and the exact `nccl-<16-digit-lowercase-hex-commId>` for NCCL v5, or `RANK_GLOBAL` and the assigned group UUID for PyTorch. Every binding needs a unique global rank, a dense zero-based local rank, stable process and device identities scoped to the owning host, and the Unix ns lifetime `[valid_from_ns, valid_until_ns)`. The registration tool checks identities and canonicalizes by local rank.

```sh
python3 sdk/framework/etrace_membership.py --input /run/etrace/rendezvous.json \
    --directory /run/etrace/registrations-17
export ETRACE_MEMBERSHIP_FILE="/run/etrace/registrations-17/${LOCAL_GROUP_RANK}.json"
```

Distribute only the matching file to each process. If several groups share a process, combine their entries under the same job's `groups` array. Rank zero alone publishes the ordered mappings in packets of at most 256 entries and at most 65,536 encoded bytes. Other ranks emit the same canonical digest with their own process and device binding. Configure a single owner per group, rank space and epoch across providers to avoid duplicate chunks. The SDK admission limit is 50,000 members. Snapshot and graph budgets apply separately. Missing support increments Python's `unsupported_contract` counter or emits an NCCL `unsupported_contract` gap. A missing registration or a mismatched identity cannot fall back to a truncated group.

Within one bounded window, ordered required members are partitioned at 256 ranks or a one-second readiness span. Leaves retain the covered rank offsets, ready bitmap, gaps, top two lower and upper times, candidate references and input digest. The binary merge verifies contiguous offsets and the final bitmap. The window and result budgets still apply. A cut without the required phases and evidence cannot authorize a complete gate.

### Verbs

Link `libetrace-verbs.so` with [etrace_verbs.h](../sdk/rdma/etrace_verbs.h). Create one `etrace_qp_open(qp, port, lifetime)` tracker per fresh QP. Use a dedicated send CQ, a single owner for posting and polling, unique outstanding WR IDs and individually signaled sends. Replace the two corresponding calls with `etrace_post_send` and `etrace_poll_send`. The wrapper preserves verbs return codes and records only accepted requests and returned completions. Inspect `etrace_qp_dropped`, drain the CQ and call `etrace_qp_close` before releasing the QP or CQ. Overlapping WR ID reuse is ambiguous and cannot be matched again in that tracker. Unsignaled sends, shared CQs, direct verbs and opaque NCCL transports are unsupported. No remote causal link follows solely from a local completion.

An instrumented IB transport can join the NCCL v5 receive callback to its verbs post without a map. Enable network profiling in a build that emits the [IB v1 QP callback](https://github.com/NVIDIA/nccl/blob/v2.28.3-1/src/transport/net_ib.cc#L2332-L2348) with a [proxy step parent](https://github.com/NVIDIA/nccl/blob/v2.28.3-1/src/plugin/profiler.cc#L689-L700). Set `ETRACE_MEMBERSHIP_EPOCH` for the current communicator lifetime. After `etrace_qp_connect`, call `etrace_qp_profile_device(rx, ncclDeviceIndex, etrace_nccl_take_receive)` once. Keep the profiler loaded while the tracker is registered. The device index is the one exported by this transport in its QP callback.

Use `etrace_post_recv` immediately after the callback on the same proxy thread. The device, QP number and WR ID must match exactly. A one-shot marker follows the WR generation through `etrace_poll_recv`, `etrace_remote_visible` and `etrace_remote_consume`. Continue exchanging the sender's post receipt and exporting the authenticated transport facts at both endpoints. The profiler retains up to 128 pending callbacks per proxy thread and 16 distinct WR tickets per step. A post may cover a receive chain, and each participating QP needs a separate tracker and CQ. Use [the receive dispatcher](../sdk/rdma/README.md) for synchronous protocol consumers. The solver checks each receipt chain and the aggregate step length. Shared CQs, unwrapped stock transports and sockets are unsupported. Missing callbacks and ambiguous markers lose the automatic link.

Alternatively the transport owner can supply a private `ETRACE_TRANSPORT_MAP_FILE` at communicator creation. The map is limited to 2 MiB and 4,096 unique segments. An entry binds one measured NCCL receive step to the exact transfer token and connection epoch exchanged with the verbs adapter.

```json
{"job_id":"attempt-17","host_id":"node-0","segments":[
  {"group_uuid":"nccl-000000000000004d","epoch":1,"sequence_namespace":"nccl_v5:AllReduce",
   "sequence":0,"rank":0,"peer_rank":1,"channel":0,"segment":0,"attempt":0,
   "bytes":32,"transfer_id":"rdma-segment","connection_epoch":3}
]}
```

For each channel and step, the aggregate observed receive length must equal the exported segment size and cannot exceed the operation byte count. The operation retains its total length. Only a `TRANSFER` event can bind a shorter segment. One segment cannot establish whole-operation completion. The Worker checks post, remote visibility and consumption in the authorized transport export with matching identities, lengths and generations. Local completion, compatible timestamps or a map alone are insufficient. To disable bindings, remove the profile registration and map, then recreate the QP tracker and communicator.

## Acceptance and rollback

Use [acceptance.py](../benchmark/nccl/acceptance.py) only on isolated GPU runners. It requires two global ranks. With one GPU per node use the site's normal multi-node torchrun rendezvous settings. Set `ETRACE_CUPTI_UVM=1` to opt into a 30-second UVM diagnostic in this controller. A PyTorch tensor allocator need not generate any managed-memory faults.

```sh
env -u NCCL_PROFILER_PLUGIN -u CUDA_INJECTION64_PATH torchrun --standalone --nproc-per-node=2 benchmark/nccl/acceptance.py --mode baseline
torchrun --standalone --nproc-per-node=2 benchmark/nccl/acceptance.py --mode device --flight-recorder
```

The workload verifies graph replay, stream event re-recording, two communicators, all-reduce results and P2P payloads. Run five independent repetitions with distinct attempt IDs. Preserve each rank's stdout as control data. Compare measured call intervals, rank, group and step with downstream events and diagnoses, and inspect missing ranks, clock bounds and drop counters. A successful workload alone cannot certify evidence delivery or inference accuracy. Missing hardware yields exit 77 in a worker. For RDMA, separately confirm fabric selection and run a signaled verbs workload on two real endpoints. The Socket transport cannot establish RDMA coverage.

The PyTorch receiver can pass the local `REMOTE_CONSUME` event from the parsed transport batch to `sender.transport_consumed(op, event)` before `sender.emit(op, "TRANSFER", timestamp_ns, outcome="SATISFIED", segment_bytes=n)`. Use the protocol's point-to-point receive operation with explicit channel, segment and attempt. The startup map and explicit `transport=(transfer_id, connection_epoch)` remain supported.

An observed CUPTI peer memcpy can supply a service interval automatically when both devices have registered generations, stream order is resolved and the non-graph command has a single NCCL token. The Worker requires one corresponding P2P completion, the same host and process incarnation, a consistent direction and peer, and an exact byte total across up to 64 distinct commands. The executing context owns the interval. The remote device loses its full-window coverage claim if its participation cannot be independently observed. Opaque communication kernels still require direct protocol evidence.

An active device progress source can submit `sender.progress_marker(op, phase, at_ns, generation=g, completed_bytes=b)` at each `BEGIN` and `END` boundary with normalized Unix nanoseconds. The sender pairs matching generations and binds the measured service automatically on successful transfer or completion. The counter delta must equal the reported length. For a premeasured interval use `sender.record_progress(observation.op, begin_ns, end_ns)`. Pending measurements are bounded to 4,096 operations per sender and consumed once. Poll time, proxy waits and the interval between CUDA markers do not establish progress service.

Roll back by disabling the application wrappers and removing the profiler and injection environment variables before restarting the application. Disable the agent SDK socket if it is unused. Existing host probes remain independent.

## V100 correlation checks

On two Tesla V100-SXM2-32GB hosts with driver 580.126.09 the runtime copy and external correlation test succeeded with CUDA/CUPTI 12.8. With 13.0, allocation succeeded but the native CUPTI last-error query and external correlation push/pop returned `CUPTI_ERROR_INVALID_DEVICE`. The adapter reports `cupti_invalid_device` and counts discarded correlations. Treat this combination as unverified for device evidence. Check the same library, driver and device combination before enabling it. A recorded CUDA API wait measures time on the host and cannot establish lost GPU execution time on its own.

A separate three-host run on the same V100 model and driver reproduced the 13.0 failure. With both versioned builds available the selector chose 12.8 on all twelve devices. In a controlled CUDA stream barrier, the late participant alternated between two hosts. All 22 waiting targets linked to the injected kernel, including two with independent overlapping compute. The test used a credential-checked laboratory receiver, a mapped-memory release and explicit protocol observations. It establishes the measured barrier path only. NCCL proxy progress, production ownership and job-level speedup require separate verification. A pending status on a CUDA event or stream query counts as a host poll and creates no submission dependency. Other failed queries still emit `cuda_api_error`.
