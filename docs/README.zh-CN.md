<h1 align="center">eTrace</h1>

<p align="center">
  <strong>看清每一次阻塞背后的真实原因。</strong><br>
  Linux eBPF 唤醒链剖析、CUDA/NCCL GPU 等待归因、OpenTelemetry Span 关联与异构资源因果分析引擎。
</p>

<p align="center">
  <a href="https://github.com/rainyZhou2/eBPFTrace/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/rainyZhou2/eBPFTrace/actions/workflows/ci.yml/badge.svg"></a>
  <a href="https://github.com/rainyZhou2/eBPFTrace/releases"><img alt="Release" src="https://img.shields.io/github/v/release/rainyZhou2/eBPFTrace?include_prereleases&color=blue"></a>
  <a href="../LICENSE"><img alt="License: Apache-2.0" src="https://img.shields.io/badge/license-Apache--2.0-blue.svg"></a>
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
  <a href="#快速开始">快速开始</a> ·
  <a href="#核心能力">核心能力</a> ·
  <a href="#系统架构">系统架构</a> ·
  <a href="#异构资源因果引擎">因果引擎</a> ·
  <a href="#集群部署">集群部署</a> ·
  <a href="#应用与-sdk-接入">SDK 接入</a> ·
  <a href="../README.md">English</a>
</p>

---

## 无后端诊断

先用普通 Linux 账户分析[合成的 84 毫秒等待](../test/toolkit/golden/wait.etrace)。现场录制时，将 `PID` 设为已获授权的目标进程号。在提供 BTF 的主机上，用具备 BPF 和性能监测权限的账户执行两条采集命令，输出目录仅对授权用户开放。

```sh
etrace analyze --input test/toolkit/golden/wait.etrace --format json
etrace doctor -pid "$PID" -duration 30s -o wait.html -pprof wait.pprof --bundle wait.etrace
etrace record --pid "$PID" --duration 60s --job train-42.1 --out run.etrace
etrace inspect --input run.etrace --verify
etrace report --input run.etrace --out report.html
```

`PARTIAL` 会列出缺失证据，未测得的影响保持 `null`。[本地常驻与快照](../scripts/presets/README.md) · [构建、SDK 与输出契约](../sdk/analyze/README.md) · [归档格式](../api/proto/etrace/archive/v1/README.md) · [验收与回滚](reliability.md)


**eTrace** 是面向 Linux 与 GPU 负载的生产级等待时间分析器与异构资源因果引擎。它不仅能捕获线程在何处离开 CPU 阻塞、在内核态实时重建多层唤醒链，还能通过 uprobe 追踪会在 CPU 上自旋的 CUDA/NCCL 等待，将等待时间精确归属到活跃的 OpenTelemetry Span，并跨越 OS、GPU 与分布式集合通信构建带证据分级的因果依赖图。

```text
api  futex_wait
 └─ woken by refresher  mutex_unlock
     └─ waiting in do_nanosleep
         └─ woken by [hardirq]  hrtimer_wakeup
```

<p align="center">
  <img src="assets/wakeup-gpu-chain.png" alt="唤醒链重建与证据约束因果图" width="92%">
</p>

---

## 核心能力

- **内核态实时唤醒链（`sched_waking`）**：直接在内核上下文构建最多 4 跳的唤醒链路，`[hardirq]`、`[softirq]`、`[idle]` 与 `[gpu]` 作为链路终点，无需在用户态事后拼接海量事件流。
- **DWARF `.eh_frame` 无帧指针栈回溯**：Linux 5.17+ 上支持对已 `strip` 的二进制文件进行 `.eh_frame` 栈回溯（老内核或 JIT/Go 自动回退到帧指针），支持 `.symtab`、`.build-id` 调试文件及有界后台 `debuginfod` 下载。
- **GPU 与集合通信等待追踪**：动态挂载 `libcuda.so`、`libcudart.so` 与 `libnccl.so` uprobe/uretprobe；将 CUDA 调用内的真实睡眠自动折叠进 GPU 等待避免重复计数，并追踪 Stream/Event/Graph 语义与 Kernel Launch。
- **OpenTelemetry Profile 与 Span 归属**。上下文 SDK 发布 Trace 和 Span ID，Query 可关联 Jaeger、Tempo 或已存储的 Span。Collector 支持 OTLP Trace 接入。OTLP Profiles 采用[外部 Pyroscope 部署与互操作验证](../deploy/interop/README.md)。
- **证据约束因果分析（HRCG / ECS / DSE / CPA）**：将 Resource Graph 死锁环检测与无环 Execution DAG 分离，对边进行 `SEMANTIC`/`OBSERVED`/`INFERRED`/`CONFLICT` 分级，计算关键路径松弛时间（`slack_ns`）与跨 Rank 偏斜，支持资源受限的反事实离散事件仿真。
- **单机与集群一体**：单机 `etrace doctor` 无需任何后端即可输出自包含交互式 HTML 报告与 `pprof`；集群模式支持 Kubernetes + ClickHouse 水平扩展与 HA 租约调度。

---

## 快速开始

[部署预设与安装验收](../scripts/presets/README.md)涵盖单机诊断、CPU、GPU 训练、多节点 NCCL、在线推理和纯 SDK 采集。

### 1. 单机即时诊断（`etrace doctor`）

无需部署 Collector、ClickHouse 或 Jaeger：

```sh
sudo etrace doctor                                    # 全机录制 30s -> etrace-report.html
sudo etrace doctor -pid 1234 -duration 1m             # 指定进程录制
sudo etrace doctor -comm python3 -slow 20ms -pprof out.pprof
```

直接输出终端摘要与自包含 HTML 报告，包含挂起候选（录制结束仍阻塞或 GPU 自旋中的线程）、Top 唤醒链原因、最慢单次等待及交互式火焰图。

### 2. 本地启动完整集群链路（Docker Compose）

```sh
make builder   # 只需执行一次：clang、BPF 头文件、vcpkg 固定依赖（支持 SOURCEWARE_MIRROR / GITHUB_PROXY）
make e2e       # 启动 agent、collector、query、ClickHouse、Jaeger 及示例 Python 服务
```

Web UI 地址：`http://127.0.0.1:18080`（Basic 认证 `e2e`/`e2e`）· Jaeger UI：`http://127.0.0.1:16686`。

---

## 系统架构

<p align="center">
  <img src="assets/architecture.png" alt="eTrace 系统架构" width="96%">
</p>

| 组件 | 职责与高可用机制 |
|---|---|
| **`etrace agent`** | 节点侧采集器。加载 eBPF/uprobe 探针，执行 `container`（K8s Pod 元数据）与 `symbolize` 处理；通过 `ClockCalibrator` 多时钟域标定与 `ReorderWindow` 水位线重排，经有界磁盘 Spool 与带抖动指数退避投递至 Collector。 |
| **`etrace collector`** | 无状态 gRPC `IngestService`（`Push` / `PushFacts`）。负责 Token/TLS 鉴权、Batch 限额校验、本地 LRU 去重与 ClickHouse `insert_deduplication_token` 跨副本幂等写入。 |
| **`etrace graph-worker`** | 按 `(tenant, job_id, window, diagnosis_id)` 分片处理诊断窗口。多副本部署通过 `K8sLeaseCoordinator`（ServiceAccount HTTPS CAS + 单调 `fencing_token`）防脑裂，单机模式使用 `LocalLeaseCoordinator`。 |
| **`etrace query`** | 无状态 HTTP API 与嵌入式 Web UI。联合 ClickHouse 与 Jaeger 提供火焰图、`pprof`、Trace 归属，以及 `/api/v1/diagnoses*` 因果查询与仿真接口。 |

---

## 异构资源因果引擎

<p align="center">
  <img src="assets/causality-flow.zh-CN.gif" alt="异构资源因果分析流程" width="88%">
</p>

1. **统一事实与有界摄取**：覆盖 `scheduler/quota`、`synchronization/futex_lock`、`memory/vm_reclaim`、`block/blk_io`、`rdma/verbs_rdma`、`gpu/cuda_semantics` 等事件源及进程内适配器，输出带作用域身份与代际的 `causality::v1::Event`，溢出时显式发出 `CoverageGap`。
2. **HRCG 与 ECS 求解**：
   - **资源索引与规则注册表**：`Window` 按 `ResourceKey` 建立索引（$O(E \log E)$），通过可扩展 `RuleRegistry` 评估 `R-SCHED-01/02`、`R-LOCK-01`、`R-CUDA-01/02`、`R-NCCL-01`、`R-RDMA-01`。
   - **双图分离**：`ResourceGraph` 独立输出 wait-for 死锁候选环路，不污染无环 Execution DAG；支持关键路径 `slack_ns` 与 `[lower_ns, upper_ns]` 不确定区间传播。
3. **DSE 与 CPA**：量化跨 Rank 的 `HOST_ARRIVAL` / `DEVICE_READY` 偏斜与非重叠 GPU 损失；`POST /api/v1/diagnoses/{id}/simulate` 执行带资源容量约束的离散事件仿真与基线校准校验。
4. **CAI 自适应闭环**：`CaiController` 状态机（`BASELINE → TRIGGERED → TARGETED → COOLDOWN → BASELINE`，异常时进入 `DEGRADED`）消费 `ProbePlan`，配合 `HistoryRing` 与 kill-switch 动态调整探针。

### 因果诊断 API 与 Web UI

[部署、验收和回滚](causality.md) · [Linux 采集](linux-source.md) · [GPU 与通信 SDK](gpu-adapters.md) · [追采、诊断与恢复](reliability.md) · [诊断界面与作业授权](ui.md)。运行 `make test-causality-e2e` 验证双 Agent 诊断流程。

| 接口 | 用途 |
|---|---|
| `GET /api/v1/capabilities?node=<host>` | 获取节点探针能力矩阵与覆盖缺口 |
| `GET /api/v1/targets?job_id=<attempt>` | 按窗口及可选 trace ID 查找诊断目标 |
| `POST /api/v1/diagnoses` | 提交有界窗口诊断任务（需 `Idempotency-Key`） |
| `GET /api/v1/diagnoses/{id}` | 查询状态、图版本、根因候选与影响摘要 |
| `GET /api/v1/diagnoses/{id}/graph` | 分页获取因果图节点或边（`type=nodes\|edges`） |
| `GET /api/v1/diagnoses/{id}/critical-path` | 获取关键路径时间界与并列关键节点 |
| `GET /api/v1/diagnoses/{id}/collectives` | 获取集合通信成员覆盖、阶段偏斜与传播边 |
| `POST /api/v1/diagnoses/{id}/simulate` | 基于已发布图版本执行反事实优化模拟 |
| `POST /api/v1/diagnoses/{id}/cancel` | 持久化取消诊断任务 |

内置 Web UI（`/`）同时提供 **Off-CPU / Trace 视图**（`Flame graph`、`Wait paths`、`Events`、`Trace`）与 **Causality 四视图**（证据与影响报告、目标执行时间线、因果资源图、跨 Rank 阶段矩阵）。

---

## 集群部署

### 环境要求
- **目标主机**：Linux 5.8+ 且开启 BTF（`/sys/kernel/btf/vmlinux`）；GPU 等待需 Linux 5.15+；DWARF 回溯需 Linux 5.17+；具备 `CAP_BPF`、`CAP_PERFMON`、`CAP_SYS_RESOURCE` 或 root 权限。
- **构建主机**：Docker + Buildx（`make builder` 自动固定 C++20 工具链、clang 与 gRPC 1.81+）。

### Kubernetes 部署

[能力矩阵](capabilities.md)列出了启用条件、证据边界与对应测试。使用 Helm 和 Operator 部署时请先核对 [Fleet 授权、迁移和回滚步骤](fleet.md)。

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

如需启用多副本 `graph-worker` 高可用，请在 `configs/graph-worker.yaml` 中开启 `lease.k8s_enabled: true`，并为对应的 ServiceAccount 授予 `coordination.k8s.io/leases` 的 `get`/`create`/`update` 权限。

---

## 应用与 SDK 接入

- **C / C++（`sdk/c`）**：编译 `libetrace_ctx.so`（`make -C sdk/c`），在 Span 切换时调用无阻塞接口 `etrace_set_context(trace_id, span_id)` / `etrace_clear_context()`。
- **Python（`sdk/python`）**：安装 `pip install ./sdk/python`，配置 `OTEL_PYTHON_CONTEXT=etrace_contextvars_context`（或调用 `etrace_otel.install()`）。
- **GPU / 分布式（`sdk/cupti`、`sdk/nccl`、`sdk/framework`）**：提供有界 CUPTI 环形缓冲适配器、NCCL Profiler 阶段插件及 PyTorch Flight Recorder 事实转换器。

---

## 构建、基准测试与项目状态

### 常用构建与测试命令

```sh
make build            # 编译 BPF 对象并生成 bin/etrace-linux-<arch>
make test             # 运行单元测试与矩阵回放测试（etrace_tests / etrace_causality_tests / etrace_replay_tests）
make test-clickhouse  # ClickHouse 存储驱动集成测试
make test-kernel      # 特权容器 BPF 内核测试（或使用 test/kernel/qemu/run.sh）
make fmt-check        # clang-format 格式检查
```

### 实测开销（ARM64 8 线程 mutex/futex 负载，10s，`min_block=1us`）

| 模式 | 基线 ops | eTrace ops | 吞吐变化 | Agent CPU |
|---|---:|---:|---:|---|
| 全量（`sample_percent=100`） | 385,950,670 | 347,032,898 | -10.08% | 单核 0.33–0.38% |
| 常驻（`sample_percent=10`） | 382,926,292 | 375,984,685 | -1.81% | 单核 0.33–0.73% |

### 当前状态与已知限制
- **Pre-1.0 阶段**：单元测试、确定性矩阵回放测试（`etrace_replay_tests`）、ClickHouse 集成测试、端到端 e2e 链路及 QEMU Linux 5.15/6.8 内核测试已接入 CI。
- **真实 GPU/RDMA 标定**：多 GPU NCCL 归因准确率与反事实预测校准需在真实双 GPU / RDMA 环境下完成实验标定后，由 Query 校验具体诊断版本绑定的服务端实测记录。
- **唤醒链 vs 因果证明**：内核 `sched_waking` 唤醒链基于时间重叠推断；需要严格身份、代际与谓词证明时请使用因果分析引擎（`SEMANTIC` 等级）。

---

## 安全与许可证

- 生产环境部署 Collector 与 Query 时必须启用 Bearer Token / Basic 认证与 TLS（`allow_insecure` 仅限可信本地测试网络）。
- 本项目采用 **Apache-2.0** 许可证（见 [LICENSE](../LICENSE)）；内核 BPF 程序（`src/agent/source/offcpu/bpf/offcpu.bpf.c`）与 `test/scenario` 负载保留 `GPL-2.0 OR BSD-2-Clause` 双许可。
