<h1 align="center">eTrace</h1>

<p align="center">
  <strong>Every stall has a cause — when the evidence supports it.</strong><br>
  In-kernel eBPF off-CPU wakeup chains, CUDA/NCCL wait attribution, OpenTelemetry span correlation, and an evidence-constrained causality engine for Linux.
</p>

<p align="center">
  <a href="https://github.com/rainyZhou2/eBPFTrace/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/rainyZhou2/eBPFTrace/actions/workflows/ci.yml/badge.svg"></a>
  <a href="https://github.com/rainyZhou2/eBPFTrace/releases"><img alt="Release" src="https://img.shields.io/github/v/release/rainyZhou2/eBPFTrace?include_prereleases&color=blue"></a>
  <a href="LICENSE"><img alt="License: Apache-2.0" src="https://img.shields.io/badge/license-Apache--2.0-blue.svg"></a>
  <img alt="Platform: Linux 5.8+" src="https://img.shields.io/badge/platform-Linux%205.8%2B-lightgrey">
  <img alt="C++20" src="https://img.shields.io/badge/C%2B%2B-20-blue">
  <img alt="eBPF CO-RE" src="https://img.shields.io/badge/eBPF-CO--RE-8A2BE2">
  <img alt="CUDA & CUPTI" src="https://img.shields.io/badge/GPU-CUDA%20%2F%20CUPTI-76B900">
  <img alt="NCCL" src="https://img.shields.io/badge/Distributed-NCCL-00ADD8">
  <img alt="OpenTelemetry" src="https://img.shields.io/badge/OpenTelemetry-span%20attribution-6f42c1">
  <img alt="ClickHouse" src="https://img.shields.io/badge/storage-ClickHouse-ffcc01">
  <img alt="Kubernetes" src="https://img.shields.io/badge/deploy-Kubernetes-326CE5">
</p>

<p align="center">
  <a href="#quick-start">Quick Start</a> ·
  <a href="#key-capabilities">Capabilities</a> ·
  <a href="#architecture">Architecture</a> ·
  <a href="#heterogeneous-causality-engine">Causality Engine</a> ·
  <a href="#cluster-deployment">Deployment</a> ·
  <a href="#application-instrumentation">SDKs</a> ·
  <a href="docs/README.zh-CN.md">简体中文</a>
</p>

---

## Diagnose without a backend

Try the [synthetic 84 ms wait](test/toolkit/golden/wait.etrace) with an unprivileged Linux account. For a live recording set `PID` to an authorized process. Run the two capture commands with BPF and performance monitoring permissions on a BTF-enabled host. Keep the output directory private.

```sh
etrace analyze --input test/toolkit/golden/wait.etrace --format json
etrace doctor -pid "$PID" -duration 30s -o wait.html -pprof wait.pprof --bundle wait.etrace
etrace record --pid "$PID" --duration 60s --job train-42.1 --out run.etrace
etrace inspect --input run.etrace --verify
etrace report --input run.etrace --out report.html
```

`PARTIAL` identifies gaps in the evidence. Unmeasured impact stays `null`. [Local recorder and snapshots](scripts/presets/README.md) · [Build profiles, SDK and CLI contracts](sdk/analyze/README.md) · [Format](api/proto/etrace/archive/v1/README.md)


**eTrace** is a production-oriented wait-time profiler and heterogeneous causality engine for Linux and GPU workloads. It records where threads block off-CPU, reconstructs multi-hop wakeup chains in kernel context, times host-blocking CUDA/NCCL calls (including CPU-spinning waits), attributes stalls to active OpenTelemetry spans, and builds evidence-graded causal graphs across OS, GPU, and distributed collectives.

```text
api  futex_wait
 └─ woken by refresher  mutex_unlock
     └─ waiting in do_nanosleep
         └─ woken by [hardirq]  hrtimer_wakeup
```

<p align="center">
  <img src="docs/assets/wakeup-gpu-chain.png" alt="Wakeup Chain Reconstruction and Evidence-Constrained Causality" width="92%">
</p>

---

## Key Capabilities

See the [capability matrix](docs/capabilities.md) for activation requirements, evidence limits and test references.

- **In-Kernel Wakeup Chains (`sched_waking`)**: Reconstructs up to 4 wakeup hops directly inside kernel context with `[hardirq]`, `[softirq]`, `[idle]`, and `[gpu]` terminal hops—no post-hoc event-stream stitching required.
- **DWARF `.eh_frame` Stack Unwinding**: Unwinds stripped user-space binaries on Linux 5.17+ without frame pointers (falling back to frame pointers on older kernels or JIT/Go code), with `.symtab`, `.build-id`, and bounded `debuginfod` symbolization.
- **GPU & Collective Wait Attribution**: Probes `libcuda.so`, `libcudart.so`, and `libnccl.so` via uprobes/uretprobes; folds off-CPU sleeps inside CUDA calls into GPU waits without double-counting, and tracks stream/event/graph semantics plus kernel launches.
- **OpenTelemetry profiles and trace attribution**. The context SDK publishes active trace and span IDs. Query joins recorded waits with Jaeger, Tempo or stored spans. The Collector accepts OTLP traces. Use the [external Pyroscope deployment and interoperability checks](deploy/interop/README.md) for OTLP Profiles.
- **Helm Chart & Fleet Operator**: Production Helm Chart ([charts/etrace](charts/etrace)) with cert-manager mTLS hot-rotation, `global.clusterTier` sizing, kernel BTF/cgroup v2 preflight, and Prometheus/Grafana integration; plus `etrace-operator` ([deploy/fleet](deploy/fleet)) automating zero-friction `nccl,cupti,otel` Pod injection (`ETraceInstrumentation`), dynamic node probe binding (`CausalityPolicy`), and safe rollout/rollback state machines (`ETraceCluster`).
- **Evidence-Constrained Causality (HRCG / ECS / DSE / CPA)**: Separates Resource Graph deadlock cycles from acyclic Execution DAGs, grades edges (`SEMANTIC`, `OBSERVED`, `INFERRED`, `CONFLICT`), computes critical path slack & cross-rank collective skew, and runs resource-constrained counterfactual simulations.
- **Single-Binary Flexibility**: Run standalone `etrace doctor` with zero backend to emit a self-contained HTML report + `pprof`, or deploy `agent`, `collector`, `query`, and HA `graph-worker` on Kubernetes + ClickHouse.

---

## Quick Start

[Deployment presets and installation checks](scripts/presets/README.md) cover local diagnosis, CPU, GPU training, multi-node NCCL, inference and SDK-only capture.

### 1. Single-Host Diagnosis (`etrace doctor`)

No collector, ClickHouse, or Jaeger required:

```sh
sudo etrace doctor                                    # all processes, 30s -> etrace-report.html
sudo etrace doctor -pid 1234 -duration 1m             # target a specific PID
sudo etrace doctor -comm python3 -slow 20ms -pprof out.pprof
```

Generates a stdout summary and self-contained HTML report with hang candidates (still-blocked threads & spinning GPU waits), top wait causes, slowest single waits, and an interactive flame graph.

### 2. Full Stack Locally (Docker Compose)

```sh
make builder   # once: clang, BPF headers, vcpkg dependencies (supports SOURCEWARE_MIRROR / GITHUB_PROXY)
make e2e       # starts agent, collector, query, ClickHouse, Jaeger, and instrumented Python service
```

Web UI: `http://127.0.0.1:18080` (Basic auth `e2e`/`e2e`) · Jaeger UI: `http://127.0.0.1:16686`.

---

## Architecture

<p align="center">
  <img src="docs/assets/architecture.png" alt="eTrace System Architecture" width="96%">
</p>

| Component | Role & Reliability Guarantees |
|---|---|
| **`etrace agent`** | Runs per node. Loads eBPF/uprobe sources, runs `container` (K8s Pod/namespace) and `symbolize` processors, calibrates multi-domain clocks (`ClockCalibrator`), reorders events (`ReorderWindow`), and buffers batches in a bounded disk spool with jittered exponential backoff. |
| **`etrace collector`** | Stateless gRPC `IngestService` (`Push` / `PushFacts`). Enforces bearer token/TLS auth, batch limits, local LRU fast dedup, and ClickHouse `insert_deduplication_token` idempotency. |
| **`etrace graph-worker`** | Partitioned by `(tenant, job_id, window, diagnosis_id)`. Coordinates multi-replica ownership via `K8sLeaseCoordinator` (ServiceAccount HTTPS CAS + monotonic fencing tokens) or `LocalLeaseCoordinator` in single-writer mode. |
| **`etrace query`** | Stateless HTTP API + embedded Web UI. Joins ClickHouse data with Jaeger traces, serves flamegraphs/`pprof`, and exposes `/api/v1/diagnoses*` causality & simulation endpoints. |

---

## Heterogeneous Causality Engine

<p align="center">
  <img src="docs/assets/causality-flow.en.gif" alt="Causality Diagnostics Flow" width="88%">
</p>

1. **Typed Facts & Bounded Ingestion**: Multi-source adapters (`scheduler/quota`, `synchronization/futex_lock`, `memory/vm_reclaim`, `block/blk_io`, `rdma/verbs_rdma`, `gpu/cuda_semantics`, plus `sdk/cupti`, `sdk/nccl`, `sdk/framework`) emit versioned `causality::v1::Event` records with scoped identities, lifecycle generations, and explicit `CoverageGap` markers on overflow.
2. **HRCG & ECS Solver**:
   - **Resource-Indexed Evaluation**: `Window` indexes events by `ResourceKey` ($O(E \log E)$) and evaluates rules via an extensible `RuleRegistry` (`R-SCHED-01/02`, `R-LOCK-01`, `R-CUDA-01/02`, `R-NCCL-01`, `R-RDMA-01`).
   - **Dual-Graph Separation**: `ResourceGraph` detects wait-for deadlock cycles independently without corrupting the acyclic Execution DAG used for critical-path (`slack_ns`) and `[lower_ns, upper_ns]` interval-bound propagation.
3. **DSE & CPA**: Quantifies cross-rank `HOST_ARRIVAL` / `DEVICE_READY` skew and non-overlapping peer GPU impact; `POST /api/v1/diagnoses/{id}/simulate` executes resource-constrained discrete-event replay with baseline calibration checks.
4. **CAI Adaptive Control Loop**: `CaiController` (`BASELINE → TRIGGERED → TARGETED → COOLDOWN → BASELINE`, `DEGRADED` on overload/kill-switch) consumes `ProbePlan` recommendations and reconfigures active sources with hysteresis and TTL bounds.

### Causality REST API & Web UI

See the [deployment and validation guide](docs/causality.md), [Linux sources](docs/linux-source.md) and [GPU adapters](docs/gpu-adapters.md). The [reliability guide](docs/reliability.md) covers adaptive capture, recovery and hardware-independent tests. See the [diagnosis UI and access controls](docs/ui.md) for job-scoped investigations. Run `make test-causality-e2e` to check the two-agent flow.

| Endpoint | Purpose |
|---|---|
| `GET /api/v1/capabilities?node=<host>` | Node probe capability matrix and coverage gaps |
| `GET /api/v1/targets?job_id=<attempt>` | Find target event IDs by time window and optional trace ID |
| `POST /api/v1/diagnoses` | Submit bounded window diagnosis (`Idempotency-Key` required) |
| `GET /api/v1/diagnoses/{id}` | Status, graph revision, root candidates, and impact summary |
| `GET /api/v1/diagnoses/{id}/graph` | Paginated graph nodes or edges (`type=nodes\|edges`) |
| `GET /api/v1/diagnoses/{id}/critical-path` | Critical path bounds and tied critical nodes |
| `GET /api/v1/diagnoses/{id}/collectives` | Collective member coverage, phase skew, and propagation |
| `POST /api/v1/diagnoses/{id}/simulate` | Counterfactual simulation on a published graph revision |
| `POST /api/v1/diagnoses/{id}/cancel` | Persist diagnosis cancellation |

The embedded Web UI (`/`) includes both the **Off-CPU / Trace** views (`Flame graph`, `Wait paths`, `Events`, `Trace`) and the **Causality** tab (Impact & Evidence Report, Target Execution Timeline, Causal Resource Graph, Cross-Rank Phase Matrix).

---

## Cluster Deployment

### Requirements
- **Target Host**: Linux 5.8+ with BTF (`/sys/kernel/btf/vmlinux`); Linux 5.15+ for GPU uprobe cookies; Linux 5.17+ for DWARF unwinding; `CAP_BPF`, `CAP_PERFMON`, `CAP_SYS_RESOURCE` (or root).
- **Build Host**: Docker with Buildx (`make builder` pins C++20 toolchain, clang, and gRPC 1.81+ via vcpkg).

### Kubernetes

For the Helm and Operator path, follow the [Fleet deployment and rollback guide](docs/fleet.md).

```sh
make image
kubectl apply -f deploy/k8s/namespace.yaml
kubectl -n etrace create secret generic etrace-secrets \
  --from-literal=ingest-token="$(openssl rand -hex 32)" \
  --from-literal=query-token="$(openssl rand -hex 32)" \
  --from-literal=query-user=etrace \
  --from-literal=query-password="$(openssl rand -hex 16)" \
  --from-literal=clickhouse-user=default \
  --from-literal=clickhouse-password='<clickhouse-password>'
kubectl apply -f deploy/k8s/agent.yaml -f deploy/k8s/collector.yaml -f deploy/k8s/query.yaml
```

For multi-replica `graph-worker` HA, enable `lease.k8s_enabled: true` in `configs/graph-worker.yaml` and grant the ServiceAccount `get`/`create`/`update` permissions on `coordination.k8s.io/leases`.

---

## Application Instrumentation

- **C / C++ (`sdk/c`)**: Build `libetrace_ctx.so` (`make -C sdk/c`) and call non-blocking `etrace_set_context(trace_id, span_id)` / `etrace_clear_context()`.
- **Python (`sdk/python`)**: `pip install ./sdk/python` and set `OTEL_PYTHON_CONTEXT=etrace_contextvars_context` (or call `etrace_otel.install()`).
- **GPU / Distributed (`sdk/cupti`, `sdk/nccl`, `sdk/framework`)**: Bounded in-process CUPTI activity ring buffer, NCCL profiler phase hook, and PyTorch Flight Recorder translator.

---

## Build, Benchmark & Project Status

### Build & Test Commands

```sh
make build            # build BPF objects + bin/etrace-linux-<arch>
make test             # unit tests (etrace_tests, etrace_causality_tests, etrace_replay_tests)
make test-clickhouse  # ClickHouse storage driver integration tests
make test-kernel      # privileged BPF kernel tests (or test/kernel/qemu/run.sh)
make fmt-check        # clang-format verification
```

### Measured Overhead (ARM64 8-thread mutex/futex microbenchmark, 10s, `min_block=1us`)

| Profile | Baseline ops | eTrace ops | Throughput Delta | Agent CPU |
|---|---:|---:|---:|---|
| Full (`sample_percent=100`) | 385,950,670 | 347,032,898 | -10.08% | 0.33–0.38% of 1 core |
| Always-on (`sample_percent=10`) | 382,926,292 | 375,984,685 | -1.81% | 0.33–0.73% of 1 core |

### Status & Known Limitations
- **Pre-1.0**: Unit tests, deterministic replay matrix (`etrace_replay_tests`), ClickHouse storage tests, e2e stack, and QEMU Linux 5.15/6.8 kernel tests run in CI.
- **Real GPU/RDMA Calibration**: Multi-GPU NCCL attribution accuracy and counterfactual model calibration require validation on physical multi-GPU / RDMA hardware before using predictions in production. Query requires server-side calibration records bound to a published diagnosis and revision.
- **Wakeup Chains vs. Causal Proof**: Kernel wakeup chains (`sched_waking`) infer links by time overlap; use the Causality Engine (`SEMANTIC` grade) when strict identity and lifecycle proof is required.

---

## Security & License

- Collector and Query require bearer token / Basic auth and TLS in production (`allow_insecure` is for trusted local networks only).
- Licensed under **Apache-2.0** ([LICENSE](LICENSE)). Kernel BPF programs (`src/agent/source/offcpu/bpf/offcpu.bpf.c`) and `test/scenario` workloads retain `GPL-2.0 OR BSD-2-Clause`.
