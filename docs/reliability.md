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

## 交付与时钟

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

参见[压力对照](../benchmark/linux/README.md)、[求解器规模与标注结果](../benchmark/causality/solver-report.md)、[浏览器及告警测试](ui.md)。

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
