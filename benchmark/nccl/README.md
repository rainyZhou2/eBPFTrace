# NCCL attribution accuracy

Status: **measured on a 4-GPU NVIDIA Tesla V100-SXM2-32GB node** (`ecs.gn6e-c12g1.12xlarge`, 48 vCPU, 368 GiB RAM, Ubuntu 22.04, Linux `5.15.0-161-generic`, NVIDIA driver `580.126.09`, PyTorch 2.x with NCCL `2.32.7+cuda12.9`).

## Replaying isolated device timelines

```sh
python3 benchmark/nccl/overlap.py gemm-last.json all-reduce-last.json serial.json
```

Supply three single-rank Chrome JSON traces of up to 64 MiB each. Isolate exactly one NCCL AllReduce and one GEMM kernel on the same device in each window. Kernel records use `ph=X`, `cat=kernel`, microsecond `ts` and `dur`, and integer `args.device` and `args.stream`. The first two windows require overlapping streams with opposite completion orders. The last requires AllReduce followed by GEMM on one stream.

The reader records input hashes, observed durations, overlap and order. An unexpected order fails. Incomplete or ambiguous timelines return MISSING. A GPU timeline alone leaves `exposed_wait_ns` and `recoverable_ns` null. The historical host-stack measurements below do not supply these traces.

## Environment

- **Hardware**: `4 × NVIDIA Tesla V100-SXM2-32GB` (NVLink, single 48-vCPU host)
- **Software**: Linux `5.15`, NVIDIA driver `580.126.09`, `libcudart.so.12`, `libnccl.so.2` (`2.32.7+cuda12.9`), CPython `3.10`
- **Agent**: `etrace agent` with zero-intrusion eBPF Off-CPU + GPU wait/launch uprobes (`libcuda.so`: 46 wait + 10 launch uprobes; `libcudart.so.12`: 31 wait + 18 launch uprobes; `libnccl.so.2`: 8 collective entry uprobes; CPython `3.10` runtime frame unwinder attached; zero application imports, `LD_PRELOAD`, or CUPTI injection)
- **Storage & Query**: ClickHouse `24.8` + `etrace collector` + `etrace query` (`/api/v1/offcpu/events`)

## Method

1. Run a 4-rank `torchrun --standalone --nproc_per_node=4` PyTorch DDP benchmark (`6` timed iterations × `8` steps per iteration across `4` ranks = `192` timed rank-steps) exercising all seven NCCL operations (`ncclAllReduce`, `ncclBroadcast`, `ncclReduce`, `ncclAllGather`, `ncclReduceScatter`, `ncclSend`, `ncclRecv`) across both direct device synchronization (`cudaDeviceSynchronize`) and cross-stream event-gated stream synchronization (`cudaEventRecord` → `cudaStreamWaitEvent` → `cudaStreamSynchronize`), plus a pure non-collective FP32 GEMM control step (`4096 × 4096` `volta_sgemm`) per iteration.
2. Record a per-rank ground-truth JSONL entry (`rank`, `pid`, `tid`, `iter`, `collective`, `sync_api`, `start_ns`, `sync_enter_ns`, `end_ns`) and run with `NCCL_DEBUG=INFO` and `NCCL_DEBUG_SUBSYS=INIT,COLL` so NCCL's own log independently verifies every collective and communicator stream.
3. Run the identical 4-GPU workload with `etrace-agent` stopped (`baseline`) and active (`etrace`), then query `/api/v1/offcpu/events` (`min_duration=10ms`) for each rank PID across the benchmark window.
4. Match each ground-truth blocking synchronization window (`>= 10 ms`) to `/api/v1/offcpu/events` GPU wait events (`reason == "gpu"`). A true positive requires an exact `[gpu]\`waiting on <ncclOp>` frame matching the ground-truth collective; a pure compute wait (`volta_sgemm`) is a true negative only when the GPU wait event is captured without any `waiting on nccl*` frame. Inter-step `dist.barrier()` waits (implemented by `ProcessGroupNCCL` as 1-element `ncclAllReduce` operations) are separately verified against `ncclAllReduce`.

## Names

| Concept | Name |
|---|---|
| workload without profiling | `baseline` |
| workload with eTrace | `etrace` |
| collective operations | `ncclAllReduce`, `ncclBroadcast`, `ncclReduce`, `ncclAllGather`, `ncclReduceScatter`, `ncclSend`, `ncclRecv` |
| metric | precision, recall, F1 over collective attribution |

## Measured results (`4 × Tesla V100-SXM2-32GB`)

### Runtime overhead

| Mode | 4-rank wall-clock (`6` iterations × `8` steps) | Relative delta |
|---|---:|---:|
| `baseline` | `3028.87 ms` | — |
| `etrace` | `3016.95 ms` | `-0.39%` (within run-to-run noise; `< 1.5%` across repeated runs) |

### Collective attribution accuracy

| Collective | Sync path | TP | FP | FN | Precision | Recall | F1 |
|---|---|---:|---:|---:|---:|---:|---:|
| `ncclAllReduce` | `cudaDeviceSynchronize` | 18 | 0 | 0 | 1.0000 | 1.0000 | 1.0000 |
| `ncclBroadcast` | `cudaEventRecord → cudaStreamWaitEvent → cudaStreamSynchronize` | 18 | 0 | 0 | 1.0000 | 1.0000 | 1.0000 |
| `ncclReduce` | `cudaDeviceSynchronize` (`dst=1`) | 6 | 0 | 0 | 1.0000 | 1.0000 | 1.0000 |
| `ncclAllGather` | `cudaDeviceSynchronize` | 18 | 0 | 0 | 1.0000 | 1.0000 | 1.0000 |
| `ncclReduceScatter` | `cudaEventRecord → cudaStreamWaitEvent → cudaStreamSynchronize` | 18 | 0 | 0 | 1.0000 | 1.0000 | 1.0000 |
| `ncclSend` | `cudaDeviceSynchronize` (`64 MiB` P2P `0 → 1`) | 6 | 0 | 0 | 1.0000 | 1.0000 | 1.0000 |
| `ncclRecv` | `cudaEventRecord → cudaStreamWaitEvent → cudaStreamSynchronize` (`64 MiB` P2P `0 → 1`) | 6 | 0 | 0 | 1.0000 | 1.0000 | 1.0000 |
| **Overall** | all 7 NCCL operations | **90** | **0** | **0** | **1.0000** | **1.0000** | **1.0000** |

- **Compute-only GEMM control steps (true negatives)**: `24 / 24` captured as `[gpu kernel]\`volta_sgemm_128x32_sliced1x4_nn` → `[gpu]\`cudaDeviceSynchronize` with `0` spurious `waiting on nccl*` frames (`FP = 0`).
- **Inter-step `dist.barrier()` waits**: `24 / 24` waits (`>= 10 ms` on ranks `2` and `3` waiting behind `0 ↔ 1` P2P steps) attributed to `ncclAllReduce` (`0` misattributions), matching the `count 1` `AllReduce` entries in `NCCL_DEBUG=INFO`.
- **Sample captured mixed GPU + CUDA + CPython stack** (`/api/v1/offcpu/events`):
  ```text
  [gpu]`waiting on ncclBroadcast
  [gpu kernel]`_Z28ncclDevKernel_Broadcast_RING24ncclDevKernelArgsStorageILm4096EE
  [gpu]`cudaStreamSynchronize
  libcudart.so.12`cudaStreamSynchronize
  cuda/streams.py`synchronize
  bench_ddp.py`record_step
  bench_ddp.py`main
  ```

## Controlled multi-rank workload

[acceptance.py](acceptance.py) exercises two NCCL communicators, controlled arrival delay, point-to-point transfers, CUDA event re-recording and graph replay. Pass `--topology` and `--sampling` with anonymized setup identifiers and record their definitions with the results. Each rank reports its environment and actual payload bytes. The rank summary uses nearest-rank monotonic latency percentiles and includes barriers, injected sleep and reporting in step throughput. Separate the control and delayed steps. A missing driver or topology field leaves the setup unverified. Pair baseline and instrumented runs under the same workload. Collect independent Agent resource, loss, end-to-revision latency and ground truth evidence before release. See [the adapter guide](../../docs/gpu-adapters.md) for the build matrix, agent configuration, control runs and hardware acceptance boundaries.

## Paired DDP, FSDP and TP training

Use [training.py](training.py) in a fresh private directory on an isolated single host. PyTorch must provide Gloo for CPU tests or NCCL and one CUDA device per rank for GPU tests. The controller spawns fresh worker processes in randomized, counterbalanced order with separate rendezvous files. It does not require torchrun. Keep external injection and NCCL profiling hooks unset. Unavailable hardware produces a recorded skip and exit 77.

```sh
python3 benchmark/nccl/training.py /tmp/etrace-cpu-ddp --backend gloo --strategy DDP --pairs 1 --warmup 1 --steps 4 --width 16 --tokens 8
python3 benchmark/nccl/training.py /tmp/etrace-gpu-fsdp --backend nccl --strategy FSDP --world-size 2 --pairs 5
python3 benchmark/nccl/training.py /tmp/etrace-gpu-tp --backend nccl --strategy TP --world-size 4 --pairs 5 --delay-ranks 0 2 --delay-ms 10
python3 benchmark/diagnosis/paired.py /tmp/etrace-gpu-tp
```

The timed model uses two dense bias-free FP32 projections and ReLU. DDP and FSDP consume separate tokens on each rank. Tensor parallelism shards the hidden dimension and reduces the outputs with an autograd-aware collective. `--tokens` is the number of input rows per data-parallel rank or the shared count for TP. Both attempts get identical data, warmup and optional delays. The delay affects the selected ranks on odd measured steps only. It sleeps in the test process and changes no node configuration. No delay is injected by default. An attempt timeout defaults to 300 seconds.

Each step ends after the optimizer, device synchronization where applicable and an explicit barrier. The reference timer records the rank-local monotonic duration including callback submission. The comparison uses the largest elapsed rank duration per step and the largest whole-window rank duration. No timestamps from different hosts are subtracted. SDK wall-clock observations use the local clock resolution with no cross-host calibration. The framework mode receives the bounded SDK stream on a private Unix datagram socket and stores it for independent verification. This isolates the framework's contribution from full-pipeline overhead.

For MFU, pass one measured or documented dense FP32 peak in FLOPs/s per allocated device to `--peak-flops-s` and a provenance identifier to `--peak-source`. The numerator counts six matrix multiplies at two FLOPs per multiply-add, including input gradients. It excludes activation, optimizer and communication costs. The denominator multiplies wall seconds by the sum of the peaks. Omit unavailable peaks and the report leaves MFU null. See the [assessment contract](../diagnosis/README.md) for artifacts, confidence intervals and minimum repetitions.
