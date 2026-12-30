# 诊断链路的运行与验收

先按[部署顺序](causality.md)配置单租户 TLS、ClickHouse 和作业尝试 ID。新行为可分批启用。本文中的阈值仅用于说明单位，部署前应根据目标作业的基线设置。

| 范围 | 入口 | 主要验证 |
| --- | --- | --- |
| M6 交付与时钟 | Agent 的 `clock_mode`、事实队列和覆盖缺口 | 校验和、旧记录、磁盘异常、校时过期、乱序与重启 |
| M7 Linux 证据 | [探针与内核限制](linux-source.md) | 调度、竞争、配额、锁、缺页、块 I/O 与 TCP |
| M8 求解 | ClickHouse 窗口、依赖索引与增量求解 | 目标优先、窗口边界、生命周期、并列关键路径、失效与截断 |
| M9 追采 | 控制循环、阈值、端到端子诊断 | 历史起点、主机能力、预算、超时与取消 |
| M10 反事实 | Query 的 `simulate` 与 Worker 的 `references` | 独立基准、联合干预、容量变化和校准隔离 |
| M11 恢复 | 任务队列、版本快照、Kubernetes Lease、ClickHouse 副本 | 错误可见、重试上限、租约丢失、进程接管 |
| M12 调查与监控 | [Query、Grafana 和 Prometheus](ui.md) | 作业授权、只读模式、证据导航、版本比较和导出 |

## 节点预算与接收限流

Agent 的 `control.default_cluster_tier` 默认为 `medium`。Helm 使用 `global.clusterTier` 渲染该字段。Fleet 策略未指定档位时继承 Agent 默认值，显式指定时以策略为准。混合版本期间，旧 Operator 可能仍会显式发送 `medium`。

`control.session_budget` 限制同一 Agent 的常驻因果采集和动态会话的配置总额。可分别设置 `events_per_second`、`export_bytes_per_second`、`rss_bytes`、`map_bytes`、`cpu_millis` 和 `bpf_cpu_millis`，1000 毫核表示一个核。每项为 0 时不检查该维度。启用的维度要求会话有已知上界。配置前要为共享线程、其他探针和系统保留资源。实际 CPU、RSS 和内核开销仍需独立监测。

启动、替换和停止中的会话都占用预留额度。替换时按新旧会话各维度的较大值预留。传输上限无法容纳事件和触发信息时返回 HTTP 400，预算不足时返回 HTTP 429，这两种情况均保留旧会话。通过校验后若新会话启动失败，旧会话可能已停止，需要核查就绪状态并重新下发。通过 `GET /api/v1/control/status` 查看 `budget_rejections`、`committed_events_per_second` 和会话实际档位。会话变更期间状态接口可返回 503。

`control.sdk_receive_batch` 和静态采集的 `causality.sdk_receive_batch` 范围为 1 到 16，默认 1。大于 1 时使用非阻塞 `recvmmsg`，逐条校验发送者身份和截断标志。每个接收套接字按每槽 64 KiB 外加控制信息预分配，单轮最多读取 256 条，每次接收前检查 2 ms 时间预算和取消状态。观察发送端丢弃、序列缺口和队列饱和后再调整批量。

静态采集在 `causality.batch` 配置批次，动态会话使用 `control.batch`，对应 Helm 的 `agent.control.batch`。两种模式共用以下配置。

| 字段 | 默认值 | 范围与行为 |
| --- | --- | --- |
| `max_events` | 2048 | 1 到 4096，限制单批事件数 |
| `max_bytes` | 8388608 | 65600 到 8388608，实际批次还受 gRPC 上限和触发信息预留空间约束 |
| `max_delay` | `250ms` | `1ms` 到 `250ms`，限制收集线程两次检查间的等待时间 |

待处理事件数量或序列化字节数达到阈值时立即唤醒收集线程。乱序窗口尚未到期的事件继续保留，强制刷新和停止收尾会排空尾部。计时不包括乱序等待、磁盘同步和网络交付。小批次会增加同步写和 gRPC 请求次数，灰度时同时观察 `etrace_agent_facts_persisted_total`、`etrace_agent_fact_batches_sent_total`、`etrace_agent_fact_retries_total` 和积压字节。

Collector 的以下配置按单个实例生效。示例中的吞吐量和突发量需按容量实测调整。

```yaml
fact_policy:
  max_job_inflight: 4
  job_quota: {bytes_per_second: 16777216, burst_bytes: 16777216, events_per_second: 10000, burst_events: 10000}
  tenant_quota: {bytes_per_second: 33554432, burst_bytes: 33554432, events_per_second: 20000, burst_events: 20000}
```

单作业并发上限为 0 时关闭，启用时不得超过 `max_inflight`（默认 32）。每个速率与突发量须成对配置，均为 0 时关闭。字节突发量至少 8 MiB，事件突发量至少 4096。通过授权和校验的批次按 protobuf 消息大小及事件数量同时扣减作业和租户额度。并发名额在请求结束时归还，失败重试重新消耗速率额度。超限返回 gRPC `RESOURCE_EXHAUSTED`，观察 `etrace_collector_fact_throttled_total`、发送重试和积压。已有请求速率限制仍生效。未配置 `quota_slots` 时，每个副本按本地额度限流。

Helm 对应 `agent.control.sessionBudget`、`agent.control.sdkReceiveBatch`、`collector.maxJobInflight`、`collector.jobQuota`、`collector.tenantQuota`，嵌套字段沿用上述名称。先在旧配置下升级二进制，再灰度启用新配置和 Operator。回滚先还原旧模板和配置，确认旧二进制可识别所有字段后再切换版本。下列扩展均默认关闭。

### Collector 租户额度

先按 [租户 Lease 部署步骤](causality.md) 创建专用服务账号和预算对象。配置 `fact_policy.plan_k8s_enabled: true` 和 `quota_slots` 后，每个进程需要在同一租户 Lease 的 `etrace.io/fact-slots` 注解中占用一个位置。按位置数向下整除租户与单作业的字节、事件速率和突发量。每份突发量必须能容纳一个最大批次，且不超过对应速率的 20 秒额度。未启用的维度保持为 0。并发与请求次数仍按进程限制。

Helm 使用 `collector.quotaSlots`、`collector.tenantQuota`、`collector.jobQuota` 和 `causality.planServiceAccount`。位置数最多 32，必须覆盖 HPA 上限。为滚动升级的临时副本留出余量。空闲份额不会自动借给其他副本。预先创建的预算对象只需授予指定资源的 get 和 update 权限。

刷新使用 resourceVersion 条件更新，确认后从请求发起时起最多有效 20 秒。竞争者须在自己的单调时钟上观察相同脉冲至少 21 秒才能接管。失联时本地额度到期，`/readyz` 的 `fact-quota` 返回失败，新事实请求返回 `UNAVAILABLE`。检查 RBAC、租户、配置摘要和 API 延迟。保持集群内位置数及两类额度一致。调整额度或回滚前先停止相应流量、排空所有持有者并等待 21 秒，再单独重置额度注解。保留追采预算和其他注解。禁止在线删除重建 Lease 或混用全额本地限流与分摊模式。

### Worker 接管与分片

先部署支持新协议的所有 Worker，再启用 `stage_results`。每次提交前保存按内容寻址的输出并回读，租约中的 `root` 记录修订清单摘要。接管时验证作业请求、租户、输入、截止、报告及分片回执，重放已提交结果。旧修订没有该字段时继续使用固定输入重算。出现 `committed_output_unavailable` 时检查复制进度和保留期。出现摘要冲突时隔离该修订，保留原始证据。

| Worker 字段 | Helm graphWorker 字段 | 约束 |
| --- | --- | --- |
| `stage_results` | `stageResults` | 额外存储完整报告和清单 |
| `partition_shards` | `partition.shards` | 0 关闭，2 到 16 开启。须启用暂存和 Kubernetes Lease |
| `partition_min_events` | `partition.minEvents` | 默认 35000，小窗口保持原路径 |
| `partition_cluster_uid` | `partition.clusterUID` | 集群稳定标识 |
| `partition_routing_epoch` | `partition.routingEpoch` | 非零路由版本 |
| `partition_publish` | `partition.publish` | 先关闭，评估同版本影子结果后再开启 |
| `partition_large_windows` | `partition.largeWindows` | 默认关闭，要求开启候选发布和输出暂存 |
| `task_concurrency` | `taskConcurrency` | 默认 1，范围 1 到 4。每个执行线程独占增量缓存和单任务预算，并发上限还受本轮实际任务数限制 |
| `task_timeout` | `taskTimeoutSeconds` | 默认 60 秒，范围 1 到 600 秒。百万事件换主演练使用 150 秒 |

同一轮内并行处理不同诊断，仍然逐诊断申请租约。上一批的执行线程全部退出后才继续轮询。提高并发前按并发数预留求解缓存、单任务内存和数据库连接，并检查 ClickHouse 的排队、读取量与写入合并压力。回退时设为 1 并排空旧 Worker。

计划冻结请求、输入、策略、作用域、节点归属和预算。每个修订最多新增一份计划和每片一份 Lease，运维时需要计入 API 请求、对象保留和存储增长。切换配置前先排空未完成修订。分片只计算前驱已在本片闭合的节点。归并校验节点所有权和完成时间，继续计算跨片依赖，保留并列路径和环。候选必须和同输入全图的报告逐项等价。缺失结果会有限重试，摘要不符会阻止该修订发布。观察 `etrace_diagnosis_seconds` 的 `partition` 阶段和 `etrace_worker_lost_leases_total`、`etrace_worker_failures_total`。

### 迟到任务调度

先运行迁移，确认本地表与 Distributed 表的 `causality_diagnoses_v1.sequence_closed` 已可读，再滚动更新查询、采集和计算服务。列默认值为 0，旧写者无需填充。Worker 在发布时从已固定、已校验的输入判定各来源序号是否连续。截断、定向切片、分段读取、外部序号上下文、重复和缺口均保留原有复查行为。

轮询将最近 60 秒的接收记录按作业和 100 毫秒分组。已确认序号连续时，时间段和目标窗口不相交的普通记录可跳过本次重算。同组任一记录未校时、涉及生命周期、缺口或通信成员表时，重查该作业的候选窗口。分组可能多触发复查。重试、已钉住的下一版输入和每 60 秒的复核仍可唤醒任务。查询筛选只影响调度，不能证明来源全部到齐或封窗。回滚先停候选 Worker，保留新增列并用旧版本恢复按作业检查。

### 超限输入和迟到修订

开启超大窗口后，Worker 先按租户、作业、事件范围、接收截止和追踪过滤器查询去重清单。来源和连续序号段决定计算归属。分片数按行数和字节数从配置值调整到最多 512 片，单计划最多 64 个并行叶任务。每片最多 50,000 个事件、100,000 条边、32 MiB 输入、8 MiB 结果，去重原始输入总量最多 6 GiB。清单查询、重试、上下文回查和回执读写会额外消耗数据库资源，部署前需测量扫描放大。

各片校验内容摘要，独立建立来源、序号段、资源和显式前驱的索引。协调者拉取目标依赖和必要上下文，逐段校验回读事实，再运行既有语义规则。检查 `projection_inventory_mismatch`、`target_expansion_limit` 和 `partition_summary_limit` 定位无法完整展开的修订。冻结清单漂移、回执缺失或摘要冲突会阻止提交。

对证据完整、无时钟不确定性、只含固定耗时服务和显式执行栅栏的链段，叶节点验证内部边，保存原始输入和首尾见证，协调者再验证跨段边和全局序号连续性。若目标或前驱指向链段内部，按证据摘要读取相关原始分片，在所有被引用的位置重新划分链段。每个受影响的分片最多展开一次，原始输入和这次展开合计受 6 GiB 限制。先验证所有来源的序号覆盖，再解析段出口和跨段依赖，最多 4096 个链段。报告保留并列关键路径、聚合边及首尾证据。端点快照标记为定向切片，不能用于完整反事实回放。跨窗生命周期不明、存在外部资源竞争或不具备完整获胜者证据时保留保守边界。影响分析继续使用独立的受限求解器。

迟到修订重新固定截止，逐片比较输入、路由、规则和预算。变更片超过新输入行数的 30% 时全量重建。其余修订可复用未变化的叶结果，计入 `etrace_worker_reused_leaves_total`。固定服务链的完成时间随发布清单一起提交。下一任 Worker 从诊断租约取得上一版根摘要，核对输入、截止、请求和分片摘要。链段证据、前驱和耗时均未变且前驱完成时间仍相同时，复用结果并累计 `etrace_worker_reused_ports_total`。依赖变化时沿拓扑顺序传播，变化超过 30% 时整图重新计算。旧清单缺少完成时间时冷启动，根摘要不符会阻止发布。普通目标图在同一 Worker 内复用拓扑，拓扑变化时重新构建。每次都重新提取证据、并列项和松弛量。

灰度时隔离作业池，确认同版本小窗口对照、长链解析值和换主结果。回滚先暂停新任务，排空已有计划并确认提交可见，关闭超大窗口，再关闭候选发布、分片及输出暂存。保留租约及引用的证据。监控协调面对象数，包含重扫产生的计划、分片及并发名额。

### 热作业迁移与查询

先执行常规迁移，为 v1 增加可选的 `ingest_batch_ref`。确认所有物理表及 Distributed 表完成变更后启用 Collector 的 `storage.options.retain_batch_ref` 或 Helm 的 `collector.retainBatchRef`。旧行保留空引用。新行记录原去重令牌，写入确认仍由 v1 返回。

`etrace migrate` 的顶层 `fact_routes` 接受最多 64 段已结束的接收时间区间。每段指定 `tenant`、`job`、`cluster_uid`、`epoch`、`buckets`（4、16 或 64）、`begin_ns`、`end_ns`、`verify_reverse`。区间左闭右开，最长 60 秒，靠近 TTL 边界时拒绝。每个作业只运行一个迁移写入者，禁用并发 TTL 调整。按来源映射虚拟桶，复制缺少的行，双向比较去重后的全部原始列和路由列。开启反向核对时写入隔离的 `causality_events_restore_v1`。成功区间登记到 `causality_route_progress_v1`。重复区间取并集，存在空洞时不能以最大结束时间推断连续进度。复制滞后时需重跑覆盖区间。

Worker、Query 和 Collector 的 `storage.options.live_routes` 使用同一份配置。Helm 字段为 `clickhouse.liveRoutes`。按作业尝试配置 `tenant`、`job`、`cluster_uid`、`epoch`、`buckets`、`begin_ns`、`end_ns`、`events_v2_read` 和 `events_v2_write`。纳秒值使用带引号的十进制字符串。每个租户和作业组合只能配置一条，最多 16 条。默认列表为空。Helm 会把路由纳入三个消费者的 Pod 模板校验和，改动会触发滚动更新。需等上一阶段的全部副本就绪后再继续。

1. 先部署具备读取新列能力的所有服务，持续复制并核对至少一个事实 TTL。水位区间须连续。启动校验受 3200 万行和 6 GiB 扫描限制，超限会阻止启用。预先测量预算和复制延迟，按保留期滚动更新已验证区间。
2. 单独启用 `events_v2_read`，已核验的接收区间读 v2，其余仍读 v1。验证同截止的窗口、生命周期、能力清单、资源反查和待处理作业。若水位有洞或存在双向差异，移除该路由并重新核对。
3. 确认已覆盖反向复制、读回对照和回退演练，再启用 `events_v2_write`。新写入由 v2 接收，确认原始载荷集合后将缺失记录反向写入 v1，核对两侧再确认批次。v1 继续支持资源物化索引和旧版本读取。滚动期间新尾部从两表按完整记录去重，兼容旧写者。两表任一不可用均会影响确认，需配置足够的 Agent 积压容量。
4. 回滚先停新写入并排空未确认批次，以相同批次引用重试未完成的反向同步。核对接收截止和事件变体后关闭写开关，再移除读路由。保留新表、原表、索引、进度和批次引用直至回退窗口结束。

Query 的 `site_routes`（Helm 的 `query.siteRoutes`）按作业配置 `job`、`cluster_uid`、`routing_epoch` 和 `query_origin`。只允许 HTTPS 源站。调用 `GET /api/v1/site-route?job_id=...` 需要对应作业权限。可附带 `routing_epoch`，过期返回 409。各站独立授权，目录不会转发凭据。图分页沿用 `revision`，附带首屏的 `snapshot_ref` 可拒绝跨快照拼接。撤权或变更站点后，滚动更新所有 Query 副本并确认旧实例全部退出。

### 上线验收边界

[窗口与恢复试验](../benchmark/fleet/README.md)按二进制版本区分了逐轮延迟、变更分片数、换主和迁移结果。放量前保留原开关值和上一次路由区间。按以下顺序验证一个隔离作业池，每一步都核对同一截止点的快照和修订。

| 验收项 | 需要的证据 | 未满足时的处理 |
| --- | --- | --- |
| 多 Worker 发布 | 接管前后可见修订唯一，摘要匹配租约提交，迟到修订与全量求解等价 | 暂停分片发布，保留根摘要、租约和输入供复核 |
| 窗口完整性 | 独立预期来源、序号、设备覆盖、时钟和跨窗上下文均可验证 | 保留缺口，禁止用接收截止或序号连续性替代安全水位 |
| 事实表迁移 | 同一保留周期的持续核对、实际分片和副本上的双向差集为空、恢复演练通过 | 保持旧路由，已经启用写入时先排空反向同步 |
| 拥塞和恢复 | 对照组与候选组输入相同，回执、截止点事实数和唯一事件数一致，排队和可见延迟达标 | 停止扩量，分别检查发送端、落盘、Collector 重试及 Worker 排队 |
| 故障域 | 在目标节点、可用区、存储与网络上重放隔离和失联，记录恢复时间与实际缺口 | 单机容器结果仅供回归，保留现有故障域配置 |

## 离线分区核对

使用 `etrace causality-replay --input window.pb --partition-shadow 8` 比较单个窗口的全图和内存分区结果。启用时允许 1 到 512 个分区，不能与 `--preceding` 或 `--impact` 同用。该模式共享输入、协议解析、上界和证据提取，单独核对关键路径的跨分区完成时间传递和资源等待环归并。全图仍需装入内存，沿用全局求解预算。

标准错误输出包含核对状态、节点数和跨分区边数。遇到截断、无法确认的获胜分支、中断或结果差异时返回非零。成功时标准输出仍为全图结果。该命令不写入生产修订，也不验证分片租约或跨机故障恢复。

## 交付与时钟

Agent 的原生和 OTLP gRPC 客户端将连接退避上限和 DNS 重新解析最短间隔设为 5 秒。落盘队列仍按独立的退避策略重发，默认上限 30 秒并加减 20% 抖动。连接恢复后仍需等待下一次重试。中断演练同时检查重启节点的落盘补投和未重启节点的新事件可见性。排障时分开检查 DNS、通道健康、积压字节和交付重试计数。

队列按作业落盘。写新记录时同步文件和目录，文件名携带 SHA-256。没有摘要的旧记录仍可读取。校验失败或无法解析的记录进入有界隔离区。记录成功交付后才正常确认，永久拒绝和淘汰会记损失，临时错误按退避策略重试。进程可能在写入成功和确认之间中断，因此接收端仍需去重。内存中的尾部、持续写满的磁盘和无法解码的损坏记录都可能造成不可恢复的缺口。精确范围不可用时只记录批次数和原因。

`causality.clock_mode` 默认 `configured`，保留调用方提供的时钟误差。`etrace_agent_clock_synced` 的 -1 表示没有独立测量，0 表示未同步，1 表示已确认。`kernel` 只读 Linux 时间同步状态和误差界限。`file` 从绝对路径 `clock_file` 读取本机校时服务原子替换的 JSON 文件。文件最多 4096 字节，由 root 或 Agent 用户所有，禁止组或其他用户写入。时间单位为纳秒，`observed_ns` 使用本地 Unix 时间，`offset_ns` 等于参考时钟减本机时钟，`uncertainty_ns` 是校正后的正误差上限。

```json
{"source":"ptp","observed_ns":1797292800000000000,"offset_ns":-1500,"uncertainty_ns":1000}
```

文件来源可为 `ptp` 或 `chrony`。每五秒检查一次，超过 30 秒、来自未来、权限不安全或校时不可用时不再给予跨机时间界限。时钟突变、来源切换及同步状态变化更新校准代际。外部校正模式要求 SDK 时间采用同一台主机的本地时钟，避免重复校正。Agent 不修改系统时间。

同一主机、同一线程的事件都来自同一代际的单调时钟时，求解器用原始时刻查找线程前驱，避免相邻事件被两次独立校时颠倒。混用时钟或跨代际时按归一化时间检索并校验证据。误差区间重合时，跨域的线程先后关系只能作为候选。

Agent 将同一次主机采样的拟合结果和外部校时状态一起更新。原始单调时间保留原值，误差上界累加采集方误差、拟合残差、Agent 配置误差和外部同步误差。SDK 已投影到本机 Unix 时间的记录保留 SDK 提供的误差，只叠加外部同步误差。主机跳变会同时隔离这两类记录的代际。检测到采样时钟冻结或误差溢出时，不再给出可靠的跨机时序。

## 追采与预算

在已有 `configs/causality/agent.yaml` 的 `causality` 下添加所需字段。阈值为零表示关闭。无 SDK 的节点仅配置 Linux 等待阈值。`trigger_p99_ns` 使用最近一分钟内最多 100 条等待样本，满 100 条后按最近秩计算 p99，只将本身也超限的等待作为触发目标。

```yaml
causality:
  adaptive: true
  allowed_probes: [sched_detail, cgroup_quota, futex_sync, block_io, vm_reclaim, pthread_lock]
  auto_followups: true
  trigger_wait_ns: 50000000
  trigger_p99_ns: 10000000
  trigger_step_ns: 200000000
  trigger_ttft_ns: 100000000
  trigger_tpot_ns: 20000000
  probe_cooldown: 5s
  max_cpu_ratio: 0.25
  max_bpf_cpu_ratio: 0.1
  max_rss_bytes: 268435456
  max_map_bytes: 67108864
  max_export_bytes_per_second: 4194304
```

升级已有配置时，配额追采需要同时允许 `sched_detail` 和 `cgroup_quota`。只授权后者时 Agent 会拒绝缺少依赖的计划。同步 BIO 追采需要 `block_io` 和 `bio_wait`。示例保留 `vm_reclaim` 的手动授权。按需缩小白名单即可限制追采范围。

在框架真正观测到的边界调用 `EventSender.emit_latency("TTFT", begin_ns, end_ns)`。两个时间戳采用 Unix 纳秒，类型还可以是 `STEP` 和 `TPOT`。上报的是实测区间，只凭该区间不能推断设备空闲或确认因果边。

对不适合在回调中封装和发送数据报的路径，可在工作进程启动后创建一个 `etrace_latency.BufferedLatencySender`。每个实例对应一个独立来源和一个发送线程。多个回调可共享同一实例。按作业复用，禁止在 fork 后沿用父进程的实例。

```python
from etrace_latency import BufferedLatencySender

with BufferedLatencySender(socket_path, job_id=job_id, clock_error_ns=clock_error_ns,
                           capacity=8192) as sender:
    for begin_ns, end_ns in measured_intervals:
        if not sender.submit("TTFT", begin_ns, end_ns):
            record_rejected_observation()
delivery = sender.stats()
```

`submit` 返回本地入队结果。预分配区每槽 33 字节，默认 4096 槽，可选 1 到 65536 槽，另有最多 64 条在途记录及线程、序列化和套接字开销。默认不按排队时长淘汰。仅在业务要求硬时限时传入 `max_age_ms`（1 到 1000）。每份数据报遇到瞬时背压时最多重试 25 次，退避带抖动，等待预算最多 750 ms，显式时限会缩短数据发送预算。回调不等待重试。

先升级 Agent。双方协商到 `latency_frame=1` 且 PID 命名空间匹配时，连续序号按最多 64 条合并，遇到缺口切帧。未协商时逐条发送 JSON。不同容器无法识别对端 PID 时，不能依赖流回执证明接收。回滚 Agent 前先排空并重建发送端，避免沿用旧能力。用 `frames` 观察批量路径命中情况。

监控 `stats()` 返回的 `queue_full`、`expired`、`failed`、`cancelled`、`pending`、`retries` 和 `receipt_errors`。`sent` 仅代表套接字发送成功。协商到流回执时，丢弃会计入来源序号和关闭水位。关闭前先停止生产，`close()` 默认等待 2 秒。超时会请求取消剩余队列并抛出 `TimeoutError`，当前发送可能仍在完成，需要再次等待关闭。未落盘记录在进程崩溃时可能丢失。回滚时先排空，再切回原有 `EventSender` 路径。

Collector 还需显式允许创建自动诊断。限流单位为每秒事实批次，按进程执行。超限返回可重试的 `RESOURCE_EXHAUSTED`。

```yaml
fact_policy:
  auto_diagnose: true
  max_inflight: 32
  job_rate: {rate: 100, burst: 200}
  tenant_rate: {rate: 500, burst: 1000}
```

自动请求随目标事实一起进入队列。Collector 确认写入后校验目标、时间、作业和父计划。历史起点取自已持久化的最近 256 条 Linux 记录，回看最多 60 秒。新探针只能观察开启后的事件。对每个父诊断、每台主机最多创建一个子诊断，最多追采三轮，受上游计划截止时间限制。取消会传递给已有子任务。遇到过期、预算耗尽、控制通道异常或停止文件时恢复基线。BPF 运行时计数依赖内核开启统计，数值为零时可能缺少测量。Map 字节数按配置容量估算。

Agent 每五秒上报能力和开销。控制循环发现策略状态变化时也会通知采集线程更新快照。短时追采可能在常规心跳间隔内结束，验收时应核对快照序号、实际启用的来源和策略状态。`probe_cooldown` 调整探针恢复后的冷却期，本地异常触发另有 30 秒的重复触发限制。

使用 `GET /api/v1/diagnoses?job_id=...` 查询最近 64 个根诊断，`/{id}/followups` 用于逐级查看子任务。作业令牌必须提供授权的作业 ID 查询能力。只读令牌不能提交、取消或执行模拟。写入端使用按租户隔离的信任域。

控制循环取事实队列和计划回执队列中较高的占用率。连续 10 秒超过 80% 或单次超过 90% 时撤回追采。占用率低于 60% 且其他预算持续健康满冷却期后恢复基线。观察 `etrace_agent_probe_queue_limited` 和回执的 `queue_pressure` 原因。动态会话请求的事件率上限不能超过所选集群档位。动态会话内部指标不单独暴露在主 Agent 的 Prometheus 注册表，按作业查看心跳和计划回执。

### 从图节点回查原始等待

Agent 在过滤目标进程后标记原始等待。启用旧版 `job_attempt` 转换时由 Collector 标记，两个入口互斥。标识绑定来源、作业、节点、Agent、原始批次、序号、线程和原始时间区间。拆分 gRPC 请求会保留原批次和序号。Collector 从认证配置写入租户，并核对 `etrace.offcpu` 的作业和节点授权。第三方 SDK 无需产生此字段。

在图节点点击 **Original wait**，或读取 `GET /api/v1/diagnoses/{id}/evidence?revision={revision}&ref={evidence_ref}`。只接受已发布版本中存在的引用，沿用诊断的作业权限。原始事件和事实独立投递，查询不会用相同 Trace 或相近时间代替缺失记录。

- `AVAILABLE` 返回阻塞栈、唤醒链、Pod、Trace 和已记录的 GPU 流与 launch 数。GPU 等待记录不证明设备执行时间。
- `MISSING` 表示尚未查到记录，检查原始批次投递、分片和副本延迟。旧节点没有引用时保留原有诊断。
- `EXPIRED` 表示已超过 Query 的事件保留期限，即使合并清理滞后也不再返回原文。`CONFLICT` 表示存在不同版本的原始内容，停止回查。
- 跨作业、未知引用、未知版本返回 404。存储异常返回 503，不能解释为证据缺失。

先用一次性迁移为事件表和分布式表增加 `evidence_tenant`、`evidence_job`、`evidence_id`，再升级 Collector、Worker、Query 和 Agent。核对各端的 `ttl_days` 与实际事件表 TTL 一致。旧表上线前需单独核查 TTL，新增列迁移不会重写历史数据。旧版本可忽略新增字段。回滚时先停新采集并排空 spool，再回退服务，保留新列。不要在混合版本 Worker 间重算同一已封存修订。

### 证据健康度

`GET /api/v1/capabilities?node=…&job_id=…` 返回最近五分钟入库的最多 64 条快照，保留原始 `observations`。每条记录新增 `job_id`、`stamp` 和 `health`。令牌授权范围保持不变。纳秒值按十进制字符串传输。`observation_limit_reached` 表示已达到读取上限，不能据此断定更早的记录不存在。

| 状态 | 解释和处理 |
|---|---|
| `NO_OBSERVATION` | 当前未查到心跳。核对目标、会话与投递链路，不能据此断定采集未启动。 |
| `STALE` / `AGE_UNCERTAIN` | 整个时间区间早于查询时刻 15 秒，或区间跨过该边界。对照同一来源更高序号和本机校时状态。 |
| `CLOCK_UNKNOWN` / `CONFIGURED_CLOCK` | 缺少可验证时序，或只依赖配置的误差上界。跨机判断前核对时钟。 |
| `LOSS_REPORTED` / `DEGRADED` | 会话累计发生丢失或正在限制追采。核对诊断窗口和实际受影响的来源。 |
| `NO_ACTIVE_SOURCE` | 此快照列出的探针均未启用。检查权限和启用条件。 |

诊断详情的 `evidence_health` 给出状态、解释和下一步建议。重试与最终超时分别展示，目标未观测、证据截断和身份冲突均保留原原因码。只有完整结果、正基线、具名参考模型和显式零延迟同时成立才显示 `NO_EXCESS_DELAY`。这项判断只覆盖所比较的目标。旧客户端可忽略新增字段，历史报告和快照摘要不变。

## 求解与恢复

普通窗口按事件身份和内容确定顺序。过大时优先读取目标、显式依赖，再沿资源和通信组查找邻近事件。显式依赖最多回溯八轮，资源关联最多四轮。关联键只用于缩小读取范围，求解器仍核对完整身份。超预算的结果标记为 `PARTIAL` 或截断，禁止把缺失前置条件当作零时延。

有归一化时间的区间按半开窗口相交读取，点事件按开始时刻入窗，序号按发出顺序分配。迁移前的行缺失实际结束时间，跨窗口查询可能漏掉早于窗口开始的旧区间。缺失不可变输入时不再从实时表重建已发布修订。参见[扩展证据的发布与回滚](evidence.md)。对于窗口内的序号空洞，最多读取 512 条窗口外记录验证连续性。它们不能进入因果图。确认的投递损失按原区间影响对应窗口。生命周期最多回查前一天，能力受保留期及读取预算限制。历史版本缺少新增索引的行可参与普通窗口求解，旧数据的追溯和选择性查询可能不完整。

Worker 默认每批 8 个任务、每次预算 60 秒、最多尝试 5 次。存储调用仍受各自的连接与查询超时约束。租约按 TTL 的三分之一续约，提交前再次确认所有权。Worker 先保存输入，随后通过 Kubernetes Lease CAS 固定版本、截止时间和输入与结果的组合摘要。尚未提交时可以重新选取输入。提交后只接受相同截止时间、请求身份和摘要的快照。接管者按原始截止时间计算恢复窗口，默认上限为 60 秒 × 5 次，包含等待和退避。节点时钟偏差、积压和停机可能缩短可用窗口。单进程协调器在进程内保留未确认提交的截止时间和摘要，结果可见或任务终止后释放。上限为 4,096 个分区，满载时可清理过期超过 4 小时的记录，仍无空间会拒绝新分区。此记录无法跨进程重启保存。Worker 取得租约后重新读取发布状态，跳过已失败或仍在退避的旧任务。

空快照可能来自副本延迟，`committed_snapshot_unavailable` 会在剩余预算内重试。截止时间超出配置保留期且快照不可见时报告 `committed_snapshot_beyond_retention`，这无法证明 TTL 已执行。快照无效、超预算、重算摘要不符或恢复窗口已过时停止重试。滚动升级应确保同一快照在新旧求解器上产生相同结果，遇到 `committed_digest_mismatch` 时保留原始证据和 Lease，使用兼容版本排查。已有成功报告时默认查询继续返回该版本，使用 `GET /api/v1/diagnoses/{id}?revision=N` 查看后续版本的 `RETRYING`、`FAILED`、尝试次数、原因和下次重试时间。没有可见结果时进度记录的 `graph_revision` 为 0，不能用于模拟。

Worker 在写入前识别已经可见的相同结果，计入 `etrace_worker_publication_replays_total`。写入返回或响应丢失后，只有指定版本回读的完整结果一致才计入 `etrace_worker_publications_total`。取消不计成功，未确认会重试。该指标统计确认次数。ClickHouse 写入与 Lease 提交分开，无法通过回读推断实际插入次数。若将来需要区分首次写入与并发幂等命中，可评审存储内部返回值 `Inserted / AlreadyVisible / Cancelled / Conflict / Unknown`，保持现有 `Repository::publish` 签名，并让没有原子写入凭据的路径返回 `Unknown`。

`storage.options.fact_ttl_days` 默认 1，`diagnosis_ttl_days` 默认 7，范围均为 1–365。修改旧表 TTL 需要显式启用 `update_causal_ttl`。缩短保留期前先备份。升级时先执行 Collector 增量迁移，再部署 Worker、Query 和 Agent。滚动回退前先停自动触发，等队列排空并将 Worker 缩至单副本。保留新增表和列。旧版不理解子任务、重试及校准状态，未处理的任务应先在新版本处置。

Worker 同时核对 Lease UID、持有者、转换计数和存活时间，写入保留服务端 `resourceVersion`。同名对象重建后，旧持有者不能续约、提交或释放新对象。提交响应丢失时只回读一次，核对版本、截止时间和摘要。无法确认时停止本轮发布，保留已保存的输入供下次接管。检查 `etrace_worker_lost_leases_total`、Lease 注解和已发布修订，避免在恢复期间删除 Lease。删除对象会一并删除其中的提交记录。

### 分阶段求解与版本切换

超过 5 分钟、最长 1 小时的普通诊断窗口可使用分阶段读取。Worker 固定租户、作业、修订和截止时间，最多依次读取 12 段。只有跨段通信证据覆盖全部边界且满足总输入预算才合并。边界缺失会退回原有受限读取路径，取消或截止后不再回退。关注 `etrace_diagnosis_seconds` 的 `stage_load` 和 `load`。前者已包含在后者中。首次任务的 `queue` 从提交到开始处理，重试从允许重试时间起算。缺少提交时间或出现负时间差时省略该值。`queue_after_poll` 仅计同批任务的本地等待。跨节点测量要求节点时钟同步。

1. 先在所有本地表和分布式表执行增量迁移，再切换读取端。检查诊断表的 `submitted_ns`、`publication`、`publication_version`，工件表的 `reader_contract`、`solver_model`、`solver_rules`，以及 `causality_index_progress_v1` 表和对应物化视图。历史索引没有自动回填水位。等待受影响的事实过期或从同一来源重建后再开放完备性声明。集群账户须能读取 `system.clusters` 并向各物理分片查询 `system.one`。
2. 保留原镜像处理已固定的 `graph-v3` 修订。用 `worker_jobs` 隔离不同版本负责的作业，确认旧版本已排空后再转交作业。新修订固定 `graph-v4` 和 `execution-v2`。切换前记录队列长度、最老任务年龄、索引滞后和发布重试。新旧版本都需要适配已启用的事件契约。
3. 有发布清单的新修订在提交前和读取时核对覆盖行、边索引和输入工件。副本落后会增加重试，摘要不符时保留原始数据排查。压测时包含完整读回的查询量、内存和延迟。旧版无清单结果保留原有读取语义。
4. 回滚时暂停新增追采、预测和新作业分配，保留兼容的 Worker 完成在途修订，再回退写端与读端。保留新增字段、物化视图和已固定的快照。禁止用其他算法重算已提交修订。

## 模拟与可信度

Worker 的 `references` 按诊断、修订和模型提供独立基线。Query 只接受服务端配置文件中的校准。旧版 `simulation_calibrations` 单事件格式和 `model_version: 1` 可继续加载，仅用于离线复现。请求中的 `calibrated` 字段会被拒绝。

1. 在隔离实验中固定设备、拓扑、工作量与调度。分别进行未监测、仅监测、监测加干预的成对测量，交替或随机化顺序。独立运行按作业和时间块拆分，禁止把同一运行的多个 Step 拆到两组。审批方负责核对运行标识、采集成本、时间误差、域信息和数据来源。
2. 每条 `simulation_calibrations` 项指定 `diagnosis_id`、`revision`、`model_version: 2`、`interventions` 和 `validation`。单事件干预提供 `source_instance`、`sequence` 和 `reduction_ns`，可选 `minimum_reduction_ns` 与 `maximum_reduction_ns`。调整容量时将减量替换为 `capacity`。类别干预提供 `speedup_percent` 和 `match_operation` 或 `match_resource_kind`，后者可附带 `match_resource_id`。百分比代表减少的服务时长比例。场景键覆盖所有输入边界并忽略干预顺序。
3. `validation` 绑定 `tenant`、`job_id`、`target_source`、`target_sequence`、`snapshot_digest`、`expanded_targets_digest`、`rule_version: execution-v2`、`model`、`domain`。快照摘要沿用 Worker 清除修订后的二进制快照 SHA-256。模型名和展开集合摘要可从同一快照、同一干预的离线 C++ 回放读取。支持 `fixed_dag` 与 `resource_constrained`。受限回放要求主机本地池，所有工作片的 `replay_release_ns` 明确，池成员齐全、初始空闲、无外部占用、非抢占且服务量已扣除排队。强制 FIFO，就绪时间相同时依次按优先级、事件键排序。
4. `validation` 还需 `experiment_id`、`approved_by`、`expires_at_ns`（Unix 纳秒）、`resolution_ns`、`clock_error_ns`、`noise_ns`，以及 `training` 和 `holdout` 两组独立运行。每次运行填写实验作业 `job_id`、`run_id`、`time_block`、`unmonitored_ns`、`control_ns` 与 `scenario_ns`。标记 `warmup: true` 或填写 `discard_reason` 的运行不参与统计。两组各最多 128 条，每组至少 5 个有效样本，单条校准编码不超过 64 KiB。训练组与留出组的作业、运行 ID、时间块均不得交叉，包括热身和丢弃的记录。旧版缺少实验作业 ID 的记录保留原摘要，可用于历史审计。新预测会返回 `missing_run_job_id`。旧留出范围的历史结果标记为 `legacy_holdout_scope`。
5. 将 Query 的 `simulation.domain` 与验证记录中的 `domain` 按真实适用域分别配置，字段包含 `device`、`topology`、`driver`、`runtime`、`algorithm`、`parallelism`、`input`、`concurrency`、`scheduler`、`cache`、`workload`、`rank_layout`、`batch`。Query 逐键比对，环境变动时须同步更新当前域。经过外部实测验收再设置 `simulation.publish_predictions: true`。独立留出验证始终启用。基线和有显著方向的收益相对误差上限 `simulation.max_relative_error` 默认 0.10，只能收紧。

监测开销使用训练组的配对差 `control_ns - unmonitored_ns`。固定工作量与资源规模时使用均值。若要按工作量和资源规模拟合，在两份 `domain` 中填写目标 `workload_units` 和 `resource_units` 的十进制字符串，每次运行也要填写对应的正整数测量值。采用统一计量单位，保持其余适用域不变。训练样本须能分别识别两项系数和截距，留出组必须覆盖相同的工作量和资源组合。任一组合的平均开销与拟合值相差超过噪声带及相对误差阈值，返回 `monitoring_cost_drift`。只有匹配目标组合的记录可参与基线、收益和空闲容量评估，训练组和留出组各需要至少五次有效目标运行。

留出组以每次运行的 `control_ns - scenario_ns` 为配对差，按运行单位重采样 2,000 次，报告均值的 95% Bootstrap 区间。真实收益落在计时分辨率、两倍时钟误差界、预登记噪声阈值三者的最大值内，返回 `indistinguishable_from_noise`。区间跨零、方向不一致及超过误差门槛时均不发布预测。回退保留负的 `signed_delta_ns`，旧 `benefit_ns` 返回空。固定 DAG 的输入敏感性区间与留出置信区间分开报告。单项、边际和交互效应只解释模型，未经逐项验证时不作单项上线承诺。

已发布预测写入 `causality_artifacts_v1` 的独立类别，按租户、诊断、图修订和场景键隔离。每个场景最多保留 32 份不同预测，沿用诊断保留期。读取历史必须检查 `invalidated` 和 `invalidation_reason`。只有启用 `persist_calibrations` 才会另外保存原始校准。重启后若未携带原记录，只有将已审批的 `validation_ref` 显式加入 `simulation.active_digests` 才能恢复使用。撤销时将原记录的 `validation.revoked` 置为真，并从所有 Query 副本移除相应摘要。回滚先关闭预测发布，保留历史引用。监控 `etrace_simulation_decisions_total` 的模型和拒绝原因。

设备空闲证据另用 `trusted_stall_socket` 和 `trusted_stall_pid`，要求同 UID、匹配的存活进程和独立套接字。Collector 还要求将对应的专用采集凭证加入 `fact_policy.coverage_tokens`。该令牌必须同时出现在已有 `tokens` 中。普通 SDK 套接字禁止提交 `DeviceStall`。求解器需要完整覆盖、关联两端的协议阶段、稳定设备及物理归属。缺失证据时返回未知。

## 无 GPU 验证

```sh
make test-causality-cpu
make test-clickhouse
ETRACE_KERNEL=1 test/e2e/causality/run.sh
test/e2e/causality/ha.sh
```

第一条包括普通构建、回放和标注案例、定时干预、Python SDK、扩展证据、断连恢复和双副本测试。第二条使用独立 ClickHouse 运行存储契约测试。原有 Make 目标会先移除名为 `etrace-ch` 的容器，只能在没有同名业务容器的测试环境运行。内核场景要求允许在隔离 Linux 环境加载 BPF。最后一条需要 Kind 与 kubectl。双副本场景只有一个 Keeper 和一个分片，验证复制及读取，未覆盖 Keeper 多数派丢失。Kind 验证原 Worker 暂停、接管者恢复连接及旧进程恢复。控制阶段由 SDK 发送，GPU、NCCL、RDMA 和生产负载仍需另外验收。

`WorkerRenewal.*` 通过可控存储和租约边界重放保存快照后丢失租约、CAS 后退出、响应丢失、取消、摘要冲突和重试耗尽。Kind 脚本在首版可见后暂停原 Worker，隔离接管者的控制网络，恢复连接后核对迟到修订，再强杀接管者并恢复原进程，检查取消后的迟到事实和子任务。脚本输出轮询批次积压采样峰值、请求恢复连接到 Query 可见的时间，以及按版本统计的输入和结果摘要、重试次数。双副本脚本同步并比较两个本地表的版本和摘要。进程内故障注入无法证明对应网络故障已在真实集群复现。脚本需在独立测试环境运行，历史结果不覆盖新增场景。

使用 ClickHouse TLS 的环境还需运行 `make test-fleet-query`。该测试用临时证书验证主机名、迁移和查询授权。复用旧构建镜像时检查 `clickhouse-cpp` 是否按 `vcpkg.json` 启用了 `openssl`。缺少该特性时应使用当前清单重建镜像和构建卷，保留证书校验。

参见[双作业压测与租约接管记录](../benchmark/fleet/README.md)、[压力对照](../benchmark/linux/README.md)、[求解器规模与标注结果](../benchmark/causality/solver-report.md)、[浏览器及告警测试](ui.md)。

### M17 至 M21 的 CPU 验收记录

2026-12-15 在 ARM64 LinuxKit 隔离环境验证，基线为 `956647a`。详见[试验口径与原始数据](../benchmark/causality/solver-report.md#m17-to-m21-cpu-acceptance)。短测入口为 `make test-cpu-diagnosis`。CPU 负载与故障注入在一次性环境单独运行。

| 检查 | 本轮结果 |
| --- | --- |
| 组件与真实存储 | 137 项 CPU 单元测试、16 项 ClickHouse 测试通过。覆盖两个租户同任务 ID、快照保留和取消、延迟副本、可见版本与重试上限。 |
| 内核与界面 | 3 项 LinuxKernel、16 项 Chrome、8 项框架 SDK、6 项 QEMU 驱动脚本测试、3 项压力门槛测试通过。未重新启动 QEMU 内核矩阵。 |
| 并发和内存 | 对解码、归因、策略、Worker 及相关测试做定向插桩，ASan/UBSan 与独立 TSan 各通过 52 项。首次混用 TSan 和非插桩的 Protobuf 生成代码出现访问异常，同步重编生成代码和求解器后复测通过。第三方库没有全量重编。 |
| 真实事件与协议 | 互斥锁释放和等待进入求解器，移除释放后不再确认语义边。双 Agent 核对调度线程、代际、方向、重发、迟到修订与子诊断撤销。跨 Rank 阶段由受控 CPU 程序发送，设备影响保持未知。 |
| 规模与延迟 | 两台 Agent、单 Worker，单窗口一万条应用事件、四个独立窗口、同窗口十六个目标各测五轮。按每轮最慢目标，从最后到达到可查的 p95 分别为 0.967、1.928、2.510 秒。五轮 p95 与 p99 均为样本最大值。 |
| 恢复 | Agent 与存储重启、双副本、Kind 接管各七轮。最后两轮核对 Lease 提交摘要、截止时间和发布版本。Kind 重连至修订可见最长 6.302 秒，租约 TTL 为 8 秒。单 Keeper 和单机多容器不能证明多数派故障可恢复。 |

Worker 在一轮确认发布至少半批任务时最多连续追加三次轮询。未确认的写入、已可见的重放、取消和租约丢失不计入触发量。观察 `etrace_worker_backlog_polls_total`、`etrace_worker_pending`、`etrace_worker_input_seconds`、`etrace_worker_solver_seconds`、`etrace_worker_persist_seconds` 与存储延迟。若追加轮询使存储持续过载，先限制自动触发和追采，待积压消化后回退到 `e2b488b` 前的轮询实现。保留快照与历史版本。

规模复测从仓库根目录执行以下命令。两个多目标场景分别使用不同时间区间和共享输入。每次运行自动清理本次 Compose 项目。

```sh
make test-cpu-scale
SCALE_LAYOUT=disjoint SCALE_WINDOWS=4 make test-cpu-scale
SCALE_WINDOWS=16 make test-cpu-scale
```

### 2026-12-15 M6 至 M12 历史验证记录

本次基于 `c37aebf` 上的 M6 至 M12 改动，使用 Docker Desktop 的 ARM64 LinuxKit 7.0.14、GCC 14.2 和 ClickHouse 24.8。以下结果仅覆盖隔离环境。

| 检查 | 结果与范围 |
| --- | --- |
| C++ 与存储 | 连接真实 ClickHouse 后 222 项通过，随机顺序重复 20 轮均通过。默认无数据库的单元测试运行 211 项，另外 11 项需要独立数据库。 |
| 回放与校准 | 7 项回放通过。19 个标注场景中有 12 个结果不完整。6 条预期语义边均命中，未发现额外确认边。独立计时干预使用受控等待。 |
| 内核与 SDK | 14 项 Linux 内核测试通过，GPU 相关路径用测试库模拟。Python SDK 通过 12 项，缺少可选 CUPTI 动态库的 1 项跳过。 |
| 诊断链路 | 实际加载调度探针后连续两次跑通同线程唤醒、SDK 到达、受控跨 Rank 传输、追采、取消和 TTFT 阈值。没有设备证据时对端 GPU 影响保持未知。 |
| 采集开销 | 0.5 核、256 MiB 下每种模式独立跑 6 轮。常驻和全量追采的吞吐中位数分别下降 2.70% 和 11.04%，均超过 2% 和 5% 的目标。常驻 p99 增加 1.82%。上线前应限制探针范围和持续时间并重新压测。 |
| 故障恢复 | TLS 写入、断连积压、Agent 强杀、数据库重启、迟到修订、第二副本收数和 Kind 中的 Lease 接管通过。 |
| 检测工具 | ASan 与 UBSan 通过 222 项及 7 项回放。定向 TSan 通过 65 项及 7 项回放。全量 TSan 在 gRPC 事件引擎和 Abseil 容器路径报告竞态，无项目代码的 gRPC 最小程序也可复现，仍需进一步排查。 |
| 界面与告警 | 15 项离线浏览器测试通过。Prometheus 检查 9 条规则及其测试。Grafana 验证了仪表盘加载。 |

尚未覆盖真实 CUDA、NCCL 与 RDMA、多故障域切换、长期稳定性和生产工作负载上的误归因率。上线前需在目标集群验证诊断覆盖率、误确认率、探针开销、故障恢复和回滚。
