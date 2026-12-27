# 从 Linux 采集到分布式诊断

## 运行路径

`agent` 在指定 PID 上加载 [Linux CO-RE 探针](linux-source.md)，通过私有 Unix 数据报套接字接收 [GPU 和通信 SDK](gpu-adapters.md) 的事件。Agent 补齐主机和作业身份，归一化时钟，把有界重排后的事件写入本地队列，再经 TLS gRPC 发送给 Collector。Collector 按服务端租户写入 ClickHouse。Query 提交任务，Graph Worker 固定输入截止时间，按已验证的依赖求解，最后发布诊断版本。迟到事件可能产生新版本。

每个作业尝试使用唯一的 `ETRACE_JOB_ID`。共用同一个作业 ID 的参与者必须属于同一个信任域。每个租户使用独立的 Collector、Query 凭证及 Worker 配置。采集端仍按租户划分信任域。Query 的普通令牌可访问整个租户，可使用[作业级令牌](ui.md)单独限制查询范围。SDK 进程与 Agent 使用同一有效 UID，套接字目录由 Agent 所有且禁止组和其他用户写入。每次重启或切换作业使用独立的来源实例。旧业务路径可以继续只使用 off-CPU 批次。

扩展事件的权限、证据要求和回退步骤见[跨层证据接入与排障](evidence.md)。

### 部署顺序

1. 参考 [配置目录](../configs/causality/)。准备 `CLICKHOUSE_ADDR`、`CLICKHOUSE_USER`、`CLICKHOUSE_PASSWORD`、`ETRACE_CAUSALITY_TENANT`、独立的 `ETRACE_INGEST_TOKEN` / `ETRACE_QUERY_TOKEN`。使用 Secret 挂载服务器证书、私钥及客户端信任根。各服务的证书 SAN 应与实际主机名匹配。ClickHouse 原生连接应部署在受限网络中。
2. 先启动 Collector 完成增量建表，再启动 Query 和一个 Graph Worker。生产中由迁移账号完成建表后可关闭 `auto_migrate`。核对 `/readyz` 和服务端错误日志。
3. 在目标 Linux 节点设置 `NODE_NAME`、`ETRACE_PID`、`ETRACE_COLLECTOR`、`ETRACE_JOB_ID` 和 `ETRACE_FACT_SOCKET`。使用宿主 PID，先核对进程身份和所需 BTF、BPF 权限。为队列挂载独立持久卷，按作业清理已排空的目录。使用 `agent.yaml` 采集内核及 SDK 事件，或使用 `sdk-agent.yaml` 只接入应用事件。启动后通过 `GET /api/v1/capabilities?node=...` 核对实际可用的探针。
4. 为框架设置对应 SDK 环境。只有进程与内核采集源共享 PID、单调时钟命名空间时才设置 Python `EventSender(..., host_monotonic=True)`。实时 HOST_ARRIVAL 可与内核原始时间比较，显式传入的历史时间仍按 Unix 纳秒处理。跨主机误差必须来自实际校时观测。SDK 的 `clock_error_ns` 和 Agent 的 `causality.clock_error_ns` 分别配置，示例值不构成时钟精度保证。
5. 可在 Query 的 TLS 入口使用 mTLS 或已有 Basic 认证打开 Web UI。令牌模式可通过受控反向代理注入请求头。Causality 页可按作业和可选 trace ID 查找最近一分钟的事件、发起诊断、加载指定 ID、查看图及取消诊断。浏览器没有保存诊断凭证。

### 诊断契约

- `GET /api/v1/targets?job_id=...&begin_ns=...&end_ns=...` 返回事件 ID 和时间窗口。时间戳、序号和版本使用十进制字符串，避免 JavaScript 整数精度损失。最多列出 256 个目标，结果截断时缩短窗口。Trace 条件用于筛选目标，关联求解仍检查该作业窗口中的其他参与者。
- `POST /api/v1/diagnoses` 需要 `Idempotency-Key`。请求使用上一步的 `begin_ns`、`end_ns`、`job_id` 和选中事件的 `target`。窗口必须结束，最长一小时，起点在最近 24 小时内。重复提交相同请求返回同一 ID。新版本对同一键的不同请求返回 409，升级前已生成的 ID 仍可查。
- 轮询 `GET /api/v1/diagnoses/{id}`。拿到 `graph_revision` 后固定版本读取 `/graph?type=nodes&revision=...&offset=0&limit=200`、`/graph?type=edges`、`/critical-path` 和 `/collectives`。分页按 `next_offset` 进行。输入快照丢失、超过预算或指纹不匹配时拒绝复用。调用 `POST /api/v1/diagnoses/{id}/cancel` 取消。
- `SEMANTIC` 表示有身份、生命周期、顺序及操作证据的依赖。时间偏斜只提供排查方向。跨 rank 传输还需匹配组、成员代际、操作描述、序列空间与协议传输标识。缺 rank、冲突、来源断档、时钟重叠或未知前置条件会降低证据等级或产生 `PARTIAL`。短暂的本机排队可作为候选，跨机关键路径下界仍可为零。线程等待、关键路径收益和 GPU 空闲影响独立计算。设备证据不足时 `peer_gpu_impact_ns` 为 null。
- Worker 默认预算为 50,000 个事件、100,000 条边、32 MiB 输入。Agent 的重排缓冲上限为 16,384 个事件和 32 MiB，单个事件最多 64 KiB，单批最多 8 MiB。队列按作业独立限额。落盘后重试可能重复投递，写入令牌及窗口事件身份用于去重。进程被强制终止可能丢失仍在内存的尾部事件。

## 自适应探针与多副本

显式诊断或[可选的等待与应用时延触发](reliability.md)都可以产生探针建议。Linux Agent 每两秒拉取与主机、作业匹配的计划，按本地能力、白名单、依赖及事件预算重新计算。可通过 `cluster_tier: small | medium | large` 一键配置集群级预算基线（`small` 面向 ≤32 节点交互式调优，`medium` 面向 32–512 节点生产训练/推理，`large` 面向 512–10,000+ 节点常态哨兵，限制单机 2,500 events/s、最多 4 个并发深度探针、BPF CPU ≤1.5% 并强制开启 `require_bpf_measurement`），并基于主机 ID 施加确定性 FNV-1a 冷却抖动（`max_probe_jitter`）防止多节点同时触发重配惊群。历史环默认保存已采集的 Linux 证据（容量随 `cluster_tier` 在 256–1,024 之间调整，亦可由 `history_capacity` 覆盖）。未来启用的探针无法补录历史。计划失效、取消、控制通道失败、过载或 `kill_file` 出现时回到基线。深度探针最长 300 秒。静态 `startup_probes` 与自适应模式互斥。关注 `etrace_agent_fact_*`、`etrace_agent_sdk_rejected_total` 和 `etrace_agent_probe_state`。出现持续丢失、重试、应用 p99 回退或存储压力时停止扩量。

### 追采成本与配额

Agent 的 `causality.probe_profile_json` 可加载不超过 32 KiB 的 [ProbeProfile](../api/proto/causality/v1/events.proto) protobuf JSON 字符串。用实际测量填写 `version`、`kernel`（当前 `uname -r`）、`job_id`、`workload`、`allowance` 和最多 32 项 `sources`。每个来源需要能力目录中的 `name`、`version` 和增量 `cost`。预算和成本都须显式给出 `user_cpu_ppm`、`bpf_cpu_ppm`、`rss_bytes`、`map_bytes`、`export_bytes_per_second`、`queue_ppm`、`latency_ns`。零预算禁止该项正增量。另行执行事件率和依赖检查。内核或作业不符时启动失败。

设置成本后使用 `profile-v3`。同版本来源的 `gap` 匹配且 `attempts` 至少为 30 时，使用 `resolved / attempts` 估算闭合率，否则使用启发式权重。缺少来源成本时跳过该方案。未配置成本时保留 `heuristic-v2`。Agent 重新计算授权和预算，`ACCEPTED` 表示本地策略允许，`APPLIED` 表示实际核对探针已启用。子诊断固定父版本的证据缺口与强依赖数。连续两轮无进展、达到第三轮、到达截止时间或诊断完成时停止下发。

多副本 Collector 启用追采前，先为所有副本指定相同的租户、`fact_policy.evidence_grants` 和 `fact_policy.plan_host_limit`（默认 16，范围 1–256）。关闭追采，使用与 Worker 隔离的 Collector 命名空间。下列命令适用于已配置 TLS 和授权的诊断 Collector。请确认当前集群、命名空间和部署名。只在初次建账时执行 `create`，已有租约不得覆盖、重建或归零。

```sh
budget() {
    python3 deploy/k8s/ha/plan-budget.py --tenant "${ETRACE_CAUSALITY_TENANT:?}" \
        --namespace "${COLLECTOR_NAMESPACE:?}" --limit 16 "$1"
}
budget lease | kubectl create -f -
budget rbac | kubectl apply -f -
kubectl -n "$COLLECTOR_NAMESPACE" patch deployment etrace-collector --type strategic -p "$(budget patch)"
kubectl -n "$COLLECTOR_NAMESPACE" rollout status deployment/etrace-collector
```

在每个 Collector 设置 `fact_policy.plan_k8s_enabled: true`，确认所有副本完成切换后再开追采。每个租户只有一个配额 Lease，专用账号只能读取和更新该对象。每台主机最多一个有效计划，每作业按授权主机数每 20 台开放一个名额，向上取整，最多 4 个。冲突、配置不一致、缺少租约或 API 不可用时不能授予新计划。预留名额保留至截止时间后两秒，节点时钟须在该裕量内。关闭 Kubernetes 协调时只有进程内限额，多副本不得使用独立限额追采。回退前停止新计划，确认已撤销并等待租约过期，保留原租约与递增序号。

### Worker 接管与作业隔离

Worker 的 `storage.options.worker_jobs` 可指定最多 256 个作业 ID，在公平调度和数量限制前筛选。空列表处理全部作业。同池副本使用相同列表和租约配置。独立池使用互斥列表，核对没有遗漏或仍然处理全部作业的旧实例。

在已应用标准 [Worker 清单](../deploy/k8s/graph-worker.yaml) 的专用命名空间内，先开启现有单副本的 Lease 模式，确认滚动更新结束后再扩容。工作账号仅获该命名空间内 Lease 的 get、create、update 权限。Kubernetes 保存输入截止时间及结果摘要，接管者必须复用已提交的快照。定期检查已结束作业的 Lease 数量，归档清理必须在相关任务和补算窗口都结束以后进行。

```sh
kubectl apply -f deploy/k8s/ha/lease-rbac.yaml
kubectl -n etrace patch statefulset etrace-graph-worker --type strategic --patch-file deploy/k8s/ha/worker.patch.yaml
kubectl -n etrace rollout status statefulset/etrace-graph-worker
kubectl -n etrace scale statefulset/etrace-graph-worker --replicas=2
```

回滚时先停新增诊断并关闭自适应采集，排空 Agent 队列。多副本 Worker 先缩到一个，再恢复原清单和服务账号。按 SDK、Agent、Worker、Query、Collector 顺序退回兼容版本，保留 ClickHouse 数据。不要让无协调的旧 Worker 与多副本 Worker 同时发布。

## 模拟与验收

操作员可对已发布修订调用 `POST /api/v1/diagnoses/{id}/simulate`，提交 `graph_revision` 和 1–128 个 `interventions`。支持单事件时长减量、资源池容量和按类别减少服务时长。Query 默认关闭预测发布。只有管理员提供与快照、版本和干预范围匹配的独立实验记录并开启发布后才会返回通过验证的预测。旧版校准仅供离线复现。HTTP 200 仍可能表示拒绝，须检查 `status`、`rejection_reasons` 和可空的 `signed_delta_ns`。使用 `GET /api/v1/diagnoses/{id}/simulations/{scenario_key}?revision=R` 读取已保存的预测及其失效状态。详见[模型校准](reliability.md#模拟与可信度)。

```sh
make test build
make test-known-delay
make test-causality-e2e
ETRACE_FAILURES=1 test/e2e/causality/run.sh
test/e2e/causality/ha.sh
ETRACE_KERNEL=1 test/e2e/causality/run.sh
ETRACE_CPU_BENCH=1 test/e2e/causality/run.sh
```

- 普通 E2E 使用隔离的双 Agent、真实 TLS 接口、Worker 和 ClickHouse，SDK 阶段受控。故障模式覆盖 Collector 停机、Agent 落盘后被强制终止、数据库重启和补送。HA 脚本需要 Kind、kubectl 和 Docker，创建专用临时控制面，两个 Compose Worker 先后使用同一 Kubernetes Lease。
- 最后两项需允许临时特权容器与宿主 PID 命名空间，仅在隔离 Linux 主机执行。内核模式从接收端的受控传输标识追溯发送端真实调度事件，并验证探针开启和撤销。CPU 实验轮换无采集、调度、调度加 futex，每组五轮，报告吞吐、p99、Agent CPU、RSS 和交付计数。
- [已知延迟对照](../benchmark/causality/known_delay.cpp) 使用 40 ms 定时服务，独立测量 30 ms 的校准干预后预测 15 ms 留出场景。每个条件取 48 次中位数，完整轮换两遍四种条件的 24 种顺序以减少环境漂移。模型输入与实测基线独立采样，留出样本不参与校准。查看 [CPU 开销和校准实验数据](../benchmark/causality/README.md)。物理双卡、跨节点 RDMA、设备版本及训练性能实验见 [GPU 验收说明](gpu-adapters.md)。


### 分阶段复验

| 阶段 | 可复验的行为 | 扩量前仍需验证 |
|---|---|---|
| M0 | `make test` 覆盖代际隔离、时钟跳变、重排溢出和重放。故障模式检查已落盘的事件能在服务重启后送达 | 按实际磁盘预算验证持续断连、磁盘满和恢复耗时 |
| M1 | `make test-kernel` 在隔离 Linux 上加载探针，验证唤醒、竞争、超时和动态关闭 | 在部署内核逐项注入 CPU 限额、回收和块设备压力，对照独立计数器 |
| M2 | 运行 [SDK 构建和测试](gpu-adapters.md)，核对流、事件代际、Graph 重放与缺失记录的处理 | 两块物理 GPU，逐一核对设备时间、提交顺序、Driver 和 UVM 记录 |
| M3 | 双 Agent 场景分别检查纯偏斜和带传输身份的传播。内核模式只在发送端采集真实 Linux 调度事件，设备和传输阶段由测试程序提供 | 双节点 DDP、多个通信组、真实 RDMA 及拥塞对照，独立统计误确认、召回、未知率和根因命中率 |
| M4 | 在 Kind 上检查 Worker 被强制终止后的版本接管。在内核模式检查诊断触发探针、取消后恢复基线 | 等实际开销下对照自适应和静态采集，测量可诊断率、训练步耗时、推理延迟及多节点故障恢复 |
| M5 | `make test-known-delay` 独立验证定时服务收益。双 Agent 场景确认未校准时接口不返回收益 | 在每类部署设备上重新校准，用未参与校准的真实干预复验 |

SDK 测试可在仓库根目录执行 `PYTHONPATH=sdk/framework python3 -m unittest discover -s test/sdk`。如已构建 CUPTI 共享库，请同时设置 `ETRACE_TEST_LIBRARY` 为该文件的绝对路径。配置好 Agent 和设备 SDK 环境后，在单机双卡上执行 `torchrun --standalone --nproc-per-node=2 benchmark/nccl/acceptance.py --mode device --check`。工作进程退出码 77 表示跳过，不能计入通过次数。两节点场景按集群配置启动两个全局 rank。
