# 从 Linux 采集到分布式诊断

## 运行路径

`agent` 在指定 PID 上加载 [Linux CO-RE 探针](linux-source.md)，通过私有 Unix 数据报套接字接收 [GPU 和通信 SDK](gpu-adapters.md) 的事件。Agent 补齐主机和作业身份，归一化时钟，把有界重排后的事件写入本地队列，再经 TLS gRPC 发送给 Collector。Collector 按服务端租户写入 ClickHouse。Query 提交任务，Graph Worker 固定输入截止时间，按已验证的依赖求解，最后发布诊断版本。迟到事件可能产生新版本。

每个作业尝试使用唯一的 `ETRACE_JOB_ID`。共用同一个作业 ID 的参与者必须属于同一个信任域。每个租户使用独立的 Collector、Query 凭证及 Worker 配置。采集端按租户、作业、主机和来源逐项授权。Query 的普通令牌可访问整个租户，可使用[作业级令牌](ui.md)单独限制查询范围。SDK 进程与 Agent 使用同一有效 UID，套接字目录由 Agent 所有且禁止组和其他用户写入。每次重启或切换作业使用独立的来源实例。旧业务路径可以继续只使用 off-CPU 批次。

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

### 采集授权与触发

Collector 的 `fact_policy.evidence_grants` 对每个事件核对 `token`、`job`、`host` 和 `provider`，缺一项就拒绝整批。升级前先为各 Agent 逐项列出实际使用的来源。单机配置要求 Collector 同样设置 `ETRACE_JOB_ID` 和 `NODE_NAME`。SDK 接收器需要 `etrace-agent` 心跳授权，按使用情况再添加 `etrace-pytorch`、`etrace-pytorch-fr`、`etrace-nccl`、`etrace-cupti`、`etrace-workload`、`etrace-rdma` 和 `etrace.offcpu`。旧批次转换为事实时也核对 `etrace.offcpu`。覆盖证明额外要求 `etrace-device-coverage` 与 `coverage_tokens` 一致。仅可信 Linux Agent 可用 `etrace-linux` 凭证轮询和提交触发。普通 SDK 不得持有此凭证。

Helm 的 `causality.evidenceGrants` 每项包含 `job`、`host`、`provider`、`secretName`、`secretKey`。凭证只从 Secret 注入。授予 Linux 权限前，先按下文建立租户配额 Lease 与角色，再设置 `causality.planServiceAccount` 为对应服务账号。未配置授权时，基础性能剖析仍可运行，因果事实写入默认拒绝。

主动触发需在 Collector 启用 `fact_policy.auto_diagnose`，并逐项配置 `trigger_wait_ns`、`trigger_p99_ns`、`trigger_step_ns`、`trigger_ttft_ns`、`trigger_tpot_ns`。零表示关闭该触发器。Agent 与 Collector 阈值取较高值。P99 使用一分钟内最近 100 个等待的第 99 个顺序统计量。Collector 根据事件 ID 重读该窗口并重算，若读取预算内无法找到全部样本，拒绝触发。开启 P99 后 gRPC 发送预算另需预留 32 KiB。未配置成本画像时，负载标签为 `unclassified`，不得据此声称同负载性能回退。

追采以当前授权的计划 ID 作为 `capture_ref`。Collector 核对父修订、激活回执、采集时段及等待类别或工作负载边界。后续事件单独提交子诊断。需要预装的设备或通信插件标记为 `MANUAL_NEXT_RUN`，无可用动作的缺口标记为 `UNSUPPORTED`，两者都不下发执行。

### 追采成本与配额

Agent 的 `causality.probe_profile_json` 可加载不超过 32 KiB 的 [ProbeProfile](../api/proto/causality/v1/events.proto) protobuf JSON 字符串。用实际测量填写 `version`、`kernel`（当前 `uname -r`）、`job_id`、`workload`、`allowance` 和最多 32 项 `sources`。每个来源需要能力目录中的 `name`、`version` 和增量 `cost`。预算和成本都须显式给出 `user_cpu_ppm`、`bpf_cpu_ppm`、`rss_bytes`、`map_bytes`、`export_bytes_per_second`、`queue_ppm`、`latency_ns`。零预算禁止该项正增量。另行执行事件率和依赖检查。内核或作业不符时启动失败。

设置成本后使用 `profile-v3`。同版本来源的 `gap` 匹配且 `attempts` 至少为 30 时，使用 `resolved / attempts` 估算闭合率，否则使用启发式权重。缺少来源成本时跳过该方案。未配置成本时保留 `heuristic-v2`。Agent 重新计算授权和预算，`ACCEPTED` 表示本地策略允许，`APPLIED` 表示实际核对探针已启用。子诊断固定父版本的证据缺口与强依赖数。连续两轮无进展、达到第三轮、到达截止时间或诊断完成时停止下发。

Agent 每分钟请求一次近期闭合子任务反馈。Collector 在同一租户和作业内，最多读取一天内最近 256 个子任务，每个任务只取最新已发布修订。排除取消、截断、授权尚未结束、结果超过 128 KiB 或画像与来源不匹配的样本。只将存在新增语义证据且对应缺口已消失的结果计入闭合。统计叠加到配置中的历史计数，随能力快照送往下一次规划，不能改变历史诊断的证据等级。回执中的增量成本来自启动前和撤销时的主机遥测差值，包含同一时段的其他负载。无法测量的维度保持未设置。

授权与撤销使用同一租户账本递增序号的偶数和下一奇数，独立于诊断版本。每轮优先覆盖最晚成员、有健康遥测的对照和关键资源所在主机。超出当前授权时段的主机等待下一轮。Agent 根据单调时钟到期，重投不延长截止。滚动升级时先排空旧计划，避免新旧授权账本格式交替写入。旧 Agent 不接收新版评分计划。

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

版本化的追采来源按主机、来源版本和能力目录核对实际证据。汇总依赖和直接语义边均参与闭合判定。计划停止时，Agent 先刷新重排队列，再等待至多 750 毫秒接收迟到的导出确认。按来源查看 `deliveries` 的事件数、已导出字节、丢失量和待确认数。待确认量非零时不能认为本轮已完整送达。`shared_cost_measurement` 为真时 CPU、RSS 等为进程级观测，不能分摊为某个来源的独占开销。多副本调度在原租约中保留最近 512 次授权记录。每次最多处理 4,096 台候选主机，同时受报告字节预算限制。按角色和历史授权选择主机，在预算截断前按诊断标识和修订号轮换。

先升级全部 Collector，再升级 Agent。终止回执 `delivery_revision=1` 若仍有待确认事件，Agent 最多跟踪 64 个未结计划。收到全部确认后将第二版回执写入持久化发送队列。Collector 校验原计划、授权代次和初版计数，只允许修正待确认部分。第二版写入前进程退出可能丢失内存中的待确认状态。遇到这种情况保留初版，按不完整送达排查。回滚前停发新计划，等待已授权计划结束并排空回执。

每个来源的 `cost_scope` 表示采集线程、独立 BPF 程序或两者。采集线程计量事件进入流水线时的用户态 CPU。内核启用运行统计且程序标识和计数连续时，Agent 在追采前后读取对应程序的运行时间。共享的常驻内存和映射开销仅保留在计划级。跨主机复用样本需要匹配负载特征，缺失或迟到时无法据此触发 P99 追采。

### Worker 接管与作业隔离

升级时先完成 ClickHouse 表和物化视图迁移。配置顶层 `worker_pool` 区分监控标签，`storage.options.worker_contract_revision` 设置可处理的最高事实版本，默认 1。调度在公平排序前按租户、作业、请求时间区间和接收截止筛选可读事实，纳入重叠区间、未校准事件、缺口、窗外生命周期、成员和序列上下文。Worker 装载事实时再次核对契约和载荷类型。可选的 `storage.options.worker_payloads` 列出允许的 Event 载荷字段名，如 `execution` 和 `wait`。空列表允许全部已知载荷。接管已固定的修订时使用制品中的 `reader_contract`、`reader_payloads`、模型和规则版本。新列通过幂等迁移增加，旧快照缺少载荷目录时保留一个无载荷限制的兼容池。历史行缺少版本列时读为 0。迁移前已写过扩展事实的作业应隔离到新版池，直到旧行过期。旧二进制不识别该筛选逻辑，须先用作业清单隔离。

新快照固定接收截止、事实契约、规则和模型版本，并记录策略、时钟、成员、覆盖及拓扑摘要。接管复用已提交快照。`snapshot_state` 变为 `snapshot_expired` 时仍可读取已有诊断，重新预测和历史收益展示会被阻止。保留期由 `diagnosis_ttl_days` 决定，同池节点需要相同设置。

启用连续抽样时按 [影子回放说明](../benchmark/diagnosis/README.md#live-shadow-comparison) 设置每个副本独立的 `shadow_inbox`。默认不导出。线上发布失败或尚未确认的结果不会进入该目录。

灰度前使用 `python3 benchmark/diagnosis/shadow.py --input window.pb --baseline /opt/etrace/old --candidate /opt/etrace/new` 对同一快照执行影子回放。返回 0 表示一致，1 表示有差异，2 表示无法比较。先对照状态、证据关系和未知区间，逐项确认新增输出字段。回滚时保留扩展列和旧索引，关闭新采集源并排空已发放的追采计划。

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

多许可池接入使用 [PermitJournal](../sdk/framework/etrace_permits.py)。由资源管理器独立提供资源池清单、代次以及完整的分配日志。每次资源管理器换代都要更新来源实例。每个池含 1 至 64 个独占槽位。等待记录列出全部槽位，指定 `ANY`、`ALL` 或 `QUORUM`，并按原始序列记录续租、释放和等待结束。时间采用 Unix 纳秒，附带校准误差。租约到期时间使用有保证的最早到期时间。

用同一版本的 [服务协议](../api/proto/etrace/v1/ingest.proto) 及其依赖生成 Python 绑定，向 `push` 传入启用 TLS 的 `IngestServiceStub` 和仅允许对应作业、主机及 `etrace-linux` 来源的凭证。一次最多 4096 条，默认超时 3 秒。由日志读取方保存提交位置，确认成功才推进。超时后重发相同的批次，保留来源、序列和资源代次。回滚时停用读取方并保留提交位置。

受限资源回放按候选的完成顺序重选满足条件的分支。要求队列成员齐全、无外部占用、空初始状态、非抢占，且服务时间已剥离排队时间。排队候选的基线启动时刻必须与观测相符。等待的取消屏障必须实测，情景跨越超时边界时停止预测。事件、类别和容量干预在影响查询中升级到 L3 前，必须校验展开成员、对应 L2 路径、独立校准及可见快照。

发布设备分配变化时，在校准及发布策略的适用域中同时配置 `allocation_model` 和 `billing_scope`。前者是分配模型的 64 位小写十六进制摘要，后者是同一计费范围。缺少匹配证明时不发布分配时长变化。基线和情景下的完整服务区间均须包含在对应设备分配范围内。

校准记录中的无监测、仅监测、干预时长按独立运行配对。训练集拟合固定开销和基线偏移，留出集单独检查开销漂移、方向、误差及区间。仅当适用域声明 `idle_model` 且两组均具备独立的 `recoverable_idle_ns` 观测，才评估可恢复空闲容量。不得将该值与已释放的分配时间相加。

跨窗口离线复核使用 `etrace causality-replay --preceding ready.pb --input complete.pb`。只接受同一租户、作业、截止时间与求解策略的两个已封存相邻窗口。前窗目标为成功的 `DEVICE_READY`，后窗目标为成功的 `DEVICE_COMPLETE`。校验两份清单、相交的生命周期与序号证据，重新求解完整集合，要求两个目标通过同一已闭合门控的语义边相连。两窗共享单次求解预算。输入被裁剪、上下文冲突、缺成员或阶段边界不成立时拒绝拼接。返回的 `snapshot_state=offline_replay` 和组合摘要仅用于离线审计，不能充当线上发布修订。跨截止时间的修订需要在共同截止重新取证。

规模测试默认使用非阻塞发送。批量生产者独占一个 `EventSender` 时可为 `emit_latency` 设置 `allow_yield=True`。每条记录最多重试 25 次，复用同一事件标识，仅重试本机发送队列暂时不可用的错误。默认每次等 200 微秒。另传 `retry_budget_ms` 可启用 1 至 250 毫秒的单条单调时钟预算和带抖动退避。关闭会唤醒退避中的发送者。同一来源退避期间的新事件快速失败并计入 `dropped`，避免越过待重发事件。延迟敏感的回调应保持非阻塞，检查返回值和丢失计数。

下列命令运行双 Agent、单 Worker、每窗 10,000 条事件的 200 窗口检查。保留不同发送模式的独立结果。每轮检查起止时间不重叠、全量事实写入、修订、覆盖计数、丢失和查询可见性。记录 `delivery_retries`、`ingestion_ms` 和每个目标的 `end_to_end_ms`。汇总按每轮最慢目标计算最近秩 P95、P99。五轮短测只用于回归。任一轮失败时整次运行失败。

```sh
SCALE_TRIALS=200 SCALE_ALLOW_YIELD=1 SCALE_RETRY_BUDGET_MS=200 make test-cpu-scale
```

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
