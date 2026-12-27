# GPU and collective adapters

These optional Linux adapters run in the application. The agent receives one UTF-8 protobuf JSON `etrace.causality.v1.Event` per local UNIX datagram, up to 65,536 bytes. The standalone C SDK callback helpers remain available. They do not install CUDA or NCCL hooks.

When application-side adapters are not loaded, the agent's zero-intrusion host eBPF collectors still provide:
- **Off-CPU GPU/RDMA attribution**: `libcuda.so`, `libcudart.so`, `libnccl.so` and `libibverbs.so` uprobes track kernel launches, cross-stream `cuEventRecord -> cuStreamWaitEvent` propagation, `ibv_get_cq_event` / `ibv_reg_mr` `[rdma]` wait frames, NVIDIA hard-IRQ wakeups (`nv_post_event [nvidia]`) and CPython 3.10–3.13 mixed stacks (including `torch.compile` and Triton JIT frame normalization).
- **Linux kernel driver & fabric probes**: `nvidia_driver` (`nvidia_unlocked_ioctl`), `gpu_uvm` (UVM ioctl and replayable fault bottom-half) and `rdma_verbs` supply `OBSERVED` host-driver and fabric evidence without CUPTI or preload injection.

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

Module tests use the official header layouts and simulated boundary records. Runtime hardware acceptance is separate.

On an isolated GPU runner, check registration, CUDA Runtime copy correlation and shutdown once per toolkit with the matching library and runtime on the loader path. CUDA 12.8 collects CUDA events through synchronization activities. CUDA 13.0 enables them explicitly.

```sh
ETRACE_TEST_GPU=1 ETRACE_TEST_LIBRARY="$PWD/bin/sdk/libetrace-cupti.so" \
    PYTHONPATH=sdk/framework python3 -m unittest discover -s test/sdk -p test_session.py
```

## Configure and run

Use [agent.yaml](../configs/causality/agent.yaml) or [sdk-agent.yaml](../configs/causality/sdk-agent.yaml). Use an agent-owned private directory with a short absolute socket path. Agent and workload need the same effective UID. Restrict this trust domain to one job attempt. Use the host PID namespace for joining SDK thread IDs with Linux scheduling records. An optional `ETRACE_HOST_ID` must match the agent. Leaving it unset lets the agent fill host scope.

```sh
export ETRACE_FACT_SOCKET=/run/etrace/attempt-17/events.sock
export ETRACE_JOB_ID=attempt-17
export ETRACE_MEMBERSHIP_EPOCH=1
export ETRACE_CLOCK_ERROR_NS="${MEASURED_CLOCK_BOUND_NS:?set a measured bound}"
export CUDA_INJECTION64_PATH="$PWD/bin/sdk/libetrace-cupti.so"
export NCCL_PROFILER_PLUGIN="$PWD/bin/sdk/libnccl-profiler-etrace.so"
export PYTHONPATH="$PWD/sdk/framework${PYTHONPATH:+:$PYTHONPATH}"
```

The clock bound must cover host synchronization error and GPU timestamp interpolation. CUPTI registers a Unix nanosecond timestamp callback before activity enablement. CUDA performs its own device-to-host timestamp interpolation. Framework marker discovery adds an uncertainty interval covering time since the last negative query or submission. Sessions use clock epoch 1. After a clock step, discard the affected window and restart with a new attempt. Configure a fresh membership epoch for every communicator restart or resize. Never reuse the same attempt, group, epoch, namespace and sequence for different operations.

### CUPTI

Use `ActivitySession` in Python or call `etrace_activity_start` before CUDA initialization in C/C++. Alternatively set `CUDA_INJECTION64_PATH` to the absolute shared object path for driver injection. Choose one startup mechanism. There is no attach to an already running process. Start one session per process after fork and keep the adapter loaded until exit. On registration failure or another CUPTI subscriber, retain the host probes. Inspect stderr for ABI, availability, conflict, shutdown and dropped-record diagnostics.

Driver and Runtime API calls and kernel, memcpy and graph records share process-session correlation IDs. One command can produce multiple activities. Driver and Runtime `EventRecord*` and `StreamWaitEvent*` callbacks emit ordered `CUDA_EVENT_COMPLETE` and `CUDA_EVENT_GATE` synchronization milestones (`R-CUDA-02/1` and `R-CUDA-05/1`); when `cudaEventDisableTiming` yields zero device timestamps on `CUPTI_ACTIVITY_KIND_CUDA_EVENT`, completion is resolved from the recorded stream prefix's observed GPU activity end time. When `CUDA_INJECTION64_PATH` and `NCCL_PROFILER_PLUGIN` are loaded together without application code changes, `libnccl-profiler-etrace.so` automatically discovers `libetrace-cupti.so` in-process, opens CUPTI `CUSTOM1` correlation scopes around NCCL group/collective/P2P launches (`cuda_nccl_kernel` → `R-CUDA-04/1` → `DEVICE_READY`), and populates `gpu_device` UUIDs on NCCL collective events. Legacy `DeviceStall` intervals only identify candidates. For a verified exposed-wait lower bound, provision an exclusive activity stream and an independent attestor in [the worker configuration](evidence.md). Feed authoritative producer counters, the post-flush watermark and the ordered records to `coverage_manifests()` in `sdk/framework/etrace_device_coverage.py`. Supply observed protocol-blocking intervals separately. A kernel named `cuda_nccl_kernel` alone cannot establish a stall. Zero timestamps without a completed stream prefix yield a gap. Records with no device UUID do not acquire an invented global device identity. Graph launches use their correlation IDs. Internal graph edges and private driver symbols are unavailable. CUPTI delivery order cannot establish stream command sequence. The separate `CudaSemanticsSource` accepts ordered records from a caller that knows stream lifetime and enqueue order. Its timestamps are host monotonic nanoseconds. Supply a device completion timestamp to `record_event` only when observed. Use a fresh source per process incarnation and increase the stream generation after destruction. Call `stop` after producers stop and keep the sink alive through the call.

The session owns sixteen 256 KiB buffers and a 16,384-record asynchronous queue per process. This bounded queue absorbs bursts of Driver and Runtime callbacks. Check the drop counter and sequence gaps under the intended load. The worker serializes records, performs nonblocking sends and tracks backpressure. External-correlation storage is capped at 65,536 mappings. The optional `ActivitySession.prerequisite()` scope uses CUPTI CUSTOM2. Wrap only the preceding command that actually produces the collective input. Never wrap the collective itself.

After CUDA driver initialization call `etrace_activity_enable_uvm(seconds)` or `session.enable_uvm(seconds)` once, for 1–300 seconds. Unsupported configurations leave the ordinary activity path running. The adapter observes this process's GPU fault handling, HtoD/DtoH/DtoD migrations and throttling intervals. It omits virtual addresses, memory contents and invalid stream IDs. A fault interval ends at replay submission. Neither replay completion nor whole-device idle time is inferred. Private kernel driver hooks, GPU PM samples and warp-stall attribution are outside this adapter.

Synchronize application-owned work before the final flush. `etrace_activity_flush` asks CUPTI to deliver complete records. `etrace_activity_stop` disables collection, force-flushes remaining buffers and drains the worker. Check the return code and `etrace_activity_dropped()`. A lost last datagram cannot be detected by the receiver from a subsequent sequence number.

### NCCL and PyTorch

NCCL v5 uses the communicator hash from the NCCL initialization callback and communicator-local ranks. [NCCL increments a separate sequence per collective function](https://github.com/NVIDIA/nccl/blob/v2.29.3-1/src/plugin/profiler.cc#L432-L468). The adapter therefore assigns a function-specific namespace. P2P uses a peer-pair namespace and direction-specific counters. The two profiler callbacks identify host task arrival and enqueue only. There are no inferred proxy, kernel or transfer-completion records. One communicator owns 256 pending handles and a bounded 4,096-record queue. The profiler subscribes to task callbacks. On a two-P100 NCCL 2.29.3 run, Broadcast produced API callbacks but no collective task callbacks. Check independent workload or host probe counts before interpreting missing task records.

`ProcessGroupTrace` wraps explicit NCCL all-reduce and point-to-point calls. Use the same process-group UUID and global rank membership on all participants. Poll the returned observation from the submitting thread. Device readiness and completion require successful CUDA marker queries. For paired send/receive use a dedicated ordered channel with exactly one send and one receive per supplied sequence. The shared transfer identity is derived from the operation's group, epoch, endpoints and sequence. Ordinary all-reduce carries no transfer binding. A slow arrival alone cannot prove a peer dependency.

`EventSender.capture(membership_epoch=...)` reads the current Flight Recorder. Set `TORCH_NCCL_TRACE_BUFFER_SIZE` before PyTorch initialization. For an existing trusted decoded dictionary, use `emit_dump(dump, rank=..., membership_epoch=...)`. The file interface accepts no pickle bytes. On older PyTorch versions the in-process fallback deserializes only freshly produced runtime bytes. Unsupported operations, multiple input tensors, absent membership, missing roots and invalid timestamps are counted in `sender.invalid`. Monitor `sender.dropped` separately. Framework, Flight Recorder and NCCL sequences have independent namespaces. One sender assigns a separate source instance and contiguous event sequence to each provider. Its public `sequence` counter still counts attempts across providers.

### Verbs

Link `libetrace-verbs.so` with [etrace_verbs.h](../sdk/rdma/etrace_verbs.h). Create one `etrace_qp_open(qp, port, lifetime)` tracker per fresh QP. Use a dedicated send CQ, a single owner for posting and polling, unique outstanding WR IDs and individually signaled sends. Replace the two corresponding calls with `etrace_post_send` and `etrace_poll_send`. The wrapper preserves verbs return codes and records only accepted requests and returned completions. Inspect `etrace_qp_dropped`, drain the CQ and call `etrace_qp_close` before releasing the QP or CQ. Overlapping WR ID reuse is ambiguous and cannot be matched again in that tracker. Unsignaled sends, shared CQs, direct verbs and opaque NCCL transports are unsupported. No remote causal link follows solely from a local completion.

## Acceptance and rollback

Use [acceptance.py](../benchmark/nccl/acceptance.py) only on isolated GPU runners. It requires two global ranks. With one GPU per node use the site's normal multi-node torchrun rendezvous settings. Set `ETRACE_CUPTI_UVM=1` to opt into a 30-second UVM diagnostic in this controller. A PyTorch tensor allocator need not generate any managed-memory faults.

```sh
env -u NCCL_PROFILER_PLUGIN -u CUDA_INJECTION64_PATH torchrun --standalone --nproc-per-node=2 benchmark/nccl/acceptance.py --mode baseline
torchrun --standalone --nproc-per-node=2 benchmark/nccl/acceptance.py --mode device --flight-recorder
```

The workload verifies graph replay, stream event re-recording, two communicators, all-reduce results and P2P payloads. Run five independent repetitions with distinct attempt IDs. Preserve each rank's stdout as control data. Compare measured call intervals, rank, group and step with downstream events and diagnoses, and inspect missing ranks, clock bounds and drop counters. A successful workload alone cannot certify evidence delivery or inference accuracy. Missing hardware yields exit 77 in a worker. For RDMA, separately confirm fabric selection and run a signaled verbs workload on two real endpoints. The Socket transport cannot establish RDMA coverage.

Roll back by disabling the application wrappers and removing the profiler and injection environment variables before restarting the application. Disable the agent SDK socket if it is unused. Existing host probes remain independent.
