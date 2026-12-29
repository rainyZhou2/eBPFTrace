# 跨层证据接入与排障

从[基础部署](causality.md)开始。先在专用测试作业上启用一种来源。每次作业尝试使用新的作业 ID，设备替换必须递增代际，进程重启必须更换来源实例。各副本应加载相同的注册表、策略和规则版本。

## 证据从哪里来

| 证据 | 写入约束 | 能支持的判断 |
| --- | --- | --- |
| GPU 活动 | 独占设备的活动流、单独的证明来源、首尾清单和协议阻塞记录 | 扣除计算、拷贝和通信进展后的暴露等待下界 |
| 网络传输 | 两端分别授权，传输 ID、尝试、端点、代际和阶段必须一致 | 区分本地完成、远端可见和上层消费 |
| 存储 | 由拥有实际请求记录的服务导出命中设备、有效拓扑版本、应答集合及消费关系 | 依赖已接受的副本或分片，并检查异步操作是否被等待 |
| 主动追采 | Agent 本地策略允许，Collector 授权该作业与主机的 `etrace-linux` 回执 | 区分建议、实际启用与撤销，保留诊断修订号 |

Collector 在 TLS 和现有 `tokens` 校验后执行附加授权。将专用覆盖令牌加入 `fact_policy.coverage_tokens`。在 `fact_policy.evidence_grants` 中按 `job`、`host`、`provider` 和 `token` 逐项授权。每个普通来源、基础设施桥、Linux Agent 和 `etrace-device-coverage` 覆盖服务都需要对应授权，详见[采集授权与触发](causality.md#采集授权与触发)。生产环境分别挂载凭证，普通 SDK 进程不能读取证明服务的凭证。覆盖令牌仅允许指定作业与主机使用，不能分发给普通作业。

向 Graph Worker 顶层配置加入设备注册记录。注册项总数上限为 256。独占设备按作业、主机和设备唯一注册。共享设备须为每个来源独立指定 `source`、`attestor` 和 `contexts`，将 `sharing` 统一设置为 `mps` 或 `shared`，并保持设备及物理父设备代际一致。`heartbeat_ttl_ns` 非零时还要求覆盖心跳满足时效。缺少任一客户的完整证据时保留未知区间。这里的 `device` 是原始设备标识。HTTP 和 protobuf JSON 的 `opaque_id` 则是同一字节串的 Base64。

```yaml
device_sources:
  - job: training-1
    host: node-0
    device: gpu0
    generation: 1
    source: activities
    epoch: 3
    attestor: proof
```

独立证明进程通过 Agent 的 `trusted_stall_socket` 和 `trusted_stall_pid` 接入，或持专用凭证通过 `etrace causality-push -config <path>` 上报。CLI 的 `input` 可指向文件或标准输入 `-`，`input_format` 支持 `protobuf` 与 `json`。每批只包含同一主机和作业的 `FactBatch`。上传端对证据真实性负责，接入层无法从磁盘拓扑、普通 CUDA 调用或本地完成队列推断远端消费。

CPU 调度和存储窗口使用 [独立来源证明器](../sdk/framework/etrace_source_coverage.py)。配置 Agent 的 `causality.trusted_stall_socket` 和 `trusted_stall_pid`。存储事件经普通 `sdk_socket` 进入，`causality.storage_source_pid` 绑定独立的存储进程，不能与证明器共用 PID。先启动并固定进程身份，待 Agent 发布套接字能力后再发送。

```sh
python3 sdk/framework/etrace_source_coverage.py --policy /run/etrace/policy.json \
  --receipt /run/etrace/receipt.json --input /run/etrace/events.json \
  --socket /run/etrace/trusted.sock
```

策略和生产者回执必须独立提供相同的主机、作业、来源、证明器、代次及活动类别。类别为 `cpu_scheduler` 或 `storage_request`。输入包含 `events` 数组。仅接受从序号 1 开始的独占、完整、无采样来源。接收与落盘计数由 Agent 填入结束记录。Worker 复核时钟边界、记录摘要及计数。直接上传缺少这些计数的结果不能提升为 `VERIFIED`。来源级覆盖不代表全机覆盖。

调用 [coverage_manifests](../sdk/framework/etrace_device_coverage.py) 时传入采集器在过滤前记录的序号范围、计数、丢失量和刷新后的水位。禁止从收到的数据倒推预期数量。活动流专用于一个设备和一个覆盖窗口，必须覆盖 compute、copy 和 communication 三类活动。换窗口时更新来源和 epoch。证明进程另发 `PROTOCOL_BLOCKED` 区间，绑定首尾清单、上游就绪和本端完成事件。仅有旧版完整标记、来源断档、采样、未验证独占或无法分解的 NCCL 内核时，暴露时间保持未知。检查 `metric_semantics_version`，不得跨版本加总。版本 2 的 `peer_gpu_impact_ns` 为去重下界，不能据此承诺可恢复的 GPU 容量。

## 值班查询

从诊断报告取得修订号。向 `GET /api/v1/diagnoses/{id}/` 后追加 `claims`、`coverage`、`plans` 或 `aggregates/{aggregate_id}`，带上 `revision`，用 `offset` 和 `limit` 分页，每页上限 500。按 `reason_codes` 确认缺失的证据。设备覆盖条展示候选外界、已覆盖范围、阻塞、被工作掩盖和已证实暴露的区间，时间为归一化纳秒，左闭右开。同一评估最多展示 256 段，`intervals_truncated` 为真时使用完整计算后的指标，禁止把展示片段相加推断总量。核对计划回执中的主机、修订和实际启用的探针，回执列表最多返回 128 条。追采产生的新一次执行只用于子诊断。

通过 `POST /api/v1/impacts` 反查稳定资源。传入 `job_ids`、`resource`、`begin_ns`、`end_ns` 和 `direction: downstream`。可选 `include_exposures` 和 `max_targets`。时间用 Unix 纳秒十进制字符串。资源必须含类型、作用域、非零代际和标识。一次最多 8 个不同作业，窗口在过去 24 小时内且最长 1 小时。跨作业请求要求 Query 的 `auth.scoped_tokens` 对全部作业显式授权，并设置 `read_only: false` 和 `cross_job_impacts: true`。普通租户令牌不能提交跨作业请求。

收到 202 后用同一凭证轮询 `GET /api/v1/impacts/{impact_id}`。服务端固定输入截止时间，逐作业读取有界窗口，每个作业最多保留 512 个目标，每条路径最多 64 个节点。分页使用返回的 `next_cursor` 作为 `cursor`，每页最多 100 条。子任务被取消后旧游标失效，从第一页重新读取。检查 `boundaries`、`missing_evidence`、`topology_refs` 和 `witness_refs`。L0 表示资源暴露，L1 表示依赖成立。空列表或 PARTIAL 不能排除其他影响，L1 也不能证明性能损失。预测另按[回放校准要求](reliability.md)验证。

### 存储反查和收益上限

[存储桥接器](../sdk/storage/README.md) 读取经授权的 3FS 或对象存储不可变导出。[原生采集库](../sdk/storage/native-capture.md) 在请求、目标设备和应用消费边界写入分角色记录。部署前须接入实际服务端，核对时钟、目标代际、分片连续性与刷盘屏障。[拓扑导出器](../sdk/storage/etrace_topology.py) 读取同次采集的 Kubernetes 节点、完整 PodList 和 CMDB 路径清单，并核对节点 UID 与启动 ID。

迁移后检查各分片的 `causality_resource_index_v2` 及其物化视图，保留 v1 供回滚。v2 按资源、16 个散列分区和分钟桶组织，新视图只处理新写入。Query 按租户、已授权作业、资源代际、有效期和接收截止时间筛选候选，先扫描命中的作业，再有界扫描请求中的其余作业以覆盖旧行。原事件和快照决定结论。索引中的拓扑关联仅支持 L0。

查询响应的 `index_status` 固定在提交时刻。`processed_until_ns` 表示该请求范围对照原始事实后确认的水位，零表示未确认。`missing_shards` 列出缺行的逻辑分区。`used_fallback` 表示需要扫描未由索引确认的授权范围。超出集合预算、旧表缺行或索引不存在时检查 `index_status.boundaries`。该信息与求解结果中的 `boundaries` 分开，后者表示实际证据限制。客户端不能指定索引状态或截止时间。

当实际命中、ACK、已验证的提交条件和阻塞等待形成完整路径，且四组独立对照和时钟条件都成立时，L2 的 `delay_ns` 给出受竞争 ACK 和实际阻塞时长限制的延迟范围。异步提交以后未等待、等待晚于提交、控制组混杂、时钟不确定时不能由该路径给出延迟。

L3 只在读取时校验。按[校准流程](reliability.md#模拟与可信度)配置唯一一条 `model_version: 2` 记录，绑定当前子诊断修订 1 和目标，联合干预的每个事件都必须是 `witness_refs[0]` 或其他已验证路径的起点，且该路径有延迟界和四组对照。验证原始不可变快照后，将同一输入的目标设置为该目标，清除修订号后计算校准摘要。只有完整报告、有效批准、独立留出验证、收益为正且 95% 区间下界大于零时，才返回 `validation_ref` 和 `benefit_ns`。过期、撤销、快照变化或模型不适用时不再展示该收益。

### 运行监控

分别核对 `etrace_agent_sdk_received_total` 和 `etrace_agent_coverage_received_total` 的已接收数据报、`etrace_agent_facts_persisted_total` 的全部来源本地入队事件以及 Collector 确认批次。各计数的单位和来源不同。结合 `etrace_evidence_gaps_total`、`etrace_coverage_windows_total`、`etrace_collective_closure_total` 定位证据断档，用 `etrace_oldest_pending_seconds` 观察积压。`etrace_validation_error_ratio` 是独立验证的相对误差直方图，按模型、负载类别和基线或干预分开，不能用于估算生产误归因率。用 `etrace_diagnosis_seconds` 按阶段和状态区分写入、触发、读取、求解、发布与可见性。各阶段的分位数不能直接相加。队列年龄异常时结合 `worker_pool`、契约版本、租约状态和积压量排查。通信组按参与和缺失成员的去重并集分桶，16 个 Rank以内为 `small`，17 至 256 个 Rank为 `medium`，超过 256 个 Rank为 `large`。截断时组大小为 `unknown`。单个缺口涉及多个来源时，各来源分别计数，不能相加作为缺口总数。

## 灰度与回退

1. 备份配置并完成 ClickHouse 增量迁移。确认所有副本都有 `event_end` 和 `contract_revision`。旧行默认沿用开始时间，跨窗口的旧区间可能缺失。先升级读端，排空旧 Worker，确认新 Worker 可接管后再允许提交扩展请求。随后升级 Collector、Agent 与 SDK。
2. 用 `ETRACE_EVIDENCE=1 test/e2e/causality/run.sh` 在隔离环境核对授权拒绝、40 ms 下界、远端消费和存储依赖。用 `ETRACE_KERNEL=1` 复验 Linux 探针与取消。物理集群另做独立时间线对照和业务 P99 测量。合成记录只验证数据路径和算法。
3. 按作业观察丢失、吞吐、队列积压、部分结论、探针回执和副本可见性。出现跨代关联、未授权写入、未校准收益或持续超预算时停止扩量。冻结新请求和预测，撤销追采并确认探针卸载，停发扩展事件，排空队列。保留可读取已发布快照的 Worker、规则及配置，依次回退写端和读端。保留新增列及不可变输入，缺少快照时停止重算。

## 本地验收范围

以下结果结合 `4552782` 之后的回归和 `60b963f` 之后的新增检查。运行环境为 Docker Desktop ARM64 Linux、ClickHouse 24.8 及临时 Kind 集群。每项验证只覆盖对应路径。

| 路径 | 已检查 | 仍需独立验证 |
| --- | --- | --- |
| 采集和控制 | Linux 调度探针、线程唤醒、Rank 到达、限时追采回执、子诊断和取消。CUPTI 共享库构建、NCCL 回调和测试驱动的多设备隔离 | 真实多卡、硬件流顺序、图重放、设备复用、MIG 和共享设备的可观测范围 |
| GPU 和集合通信 | 两段活动掩盖后保留三段暴露等待，合计 40 ms。完整掩盖为零，清单丢失退回未知。聚合节点覆盖 4096 个成员，另用分片记录验证超出单事件上限的输入。离线回放核对相邻窗口的同源门控和不同接收截止时间的拒绝 | 真实训练的跨组同步、协议进度证明、设备时钟界及按硬件组合测量的采集开销 |
| 基础设施 | 授权上报、远端协议可见和消费、只读导出、时态索引、异步等待、四组对照、跨作业分页及取消后旧游标拒绝 | 双机 RDMA、上游服务端实采、3FS 与对象存储实际请求的拓扑对照和大规模索引写入放大 |
| 工作负载 | [训练与推理回调](../sdk/framework/inference/README.md)、SGLang 0.5.6 与 vLLM 0.11.0 调度对象契约、缓存代际、多 Token 间隔、取消后请求 ID 复用、同批其他输出隔离、CPU Gloo 下的 DDP、FSDP、TP 配对冒烟测试 | 真实调度器接入和流量、GPU 训练与推理的吞吐、MFU、Step P99、TTFT 和 TPOT |
| 模拟和归因 | 44 个合成真值案例中 28 个为部分结论，38 个负对照中无错误确认。另有 13 个 [CPU 盲评样本](../benchmark/diagnosis/README.md) 和受控睡眠、互斥锁实验 | 独立运行的标注集和按部署域校准的留出实验。合成样本量不足以证明生产误确认率或预测误差门槛 |
| 可用性 | Collector 中断、Agent 强杀、数据库重启、双副本摘要核对、Worker 租约接管、Collector 受限租约授权和追采撤销 | 跨故障域与 Keeper 多数派故障、生产长稳和回滚演练 |

已验证的[故障矩阵](../benchmark/diagnosis/README.md#training-inference-and-storage-faults)本地模式只注入 CPU 应用延迟。真实工作负载使用专用隔离运行器，保留每项环境、时序、恢复前后状态和跳过原因。使用相同输入、不同版本回放时核对新增字段、强边、上下界和失效原因。设备覆盖、干预收益及追采分别按环境启用。

### 容量复测

以下求解器和线程身份单项数据为历史基线。在 Linux 构建容器执行 `etrace_solver_benchmark`，每组测量五轮。表内峰值为进程 RSS，含输入构造。五轮的最近秩 P95 等于最大值。样本只用于检查回归，无法外推生产尾延迟。

| 单窗口输入 | 中位数 | P95 | 峰值 KiB | 求解范围 |
| --- | --- | --- | --- | --- |
| 10,000 | 1,728 µs | 1,847 µs | 13,304 | 完整检查输入，目标子图为 2 个节点、1 条边 |
| 100,000 | 10,831 µs | 11,890 µs | 59,788 | 超过 50,000 事件预算，仅纳入目标和紧邻前驱，返回 PARTIAL |

本轮复跑相同命令，10,000 条输入的中位数为 2,972 µs、P95 为 4,046 µs、峰值 13,720 KiB。100,000 条输入的中位数为 14,295 µs、P95 为 16,953 µs、峰值 62,360 KiB，仍然按预算返回部分结论。相比历史数据两组耗时均增加。主机负载未固定，不能据此单独量化代码变化的影响。

双 Agent、单 Worker、每窗 10,000 条事件。此前五轮的查询可见性中位数为 932 ms，最大值为 1,308 ms。此次五轮非阻塞模式中位数 492 ms、P95 为 984 ms。默认短暂等待模式中位数 923 ms、P95 为 1,132 ms。两组短测均未触发重试。另有两次非阻塞发送因套接字背压失败。首次 200 窗长测使用 25 次固定间隔重试，在第 69 窗发送失败，不能把已完成的 68 窗当作一次通过的长测。

2026-12-28 在相同的双 Agent、单 Worker 布局中重新开始 [200 窗独立运行](../benchmark/causality/scale-20261228.jsonl)。单次发送启用 200 ms 重试预算。共计 2,000,000 条事件，137 次重试。每窗全量到达、目标修订、覆盖计数和序号缺口检查均通过。此轮覆盖发送器和查询链路，之后单独修正了 Worker 的通信组指标分桶。测试二进制 SHA-256 为 `b5ab388b4ee2c4b44554945593161686b8f51517e45de7dd72c7d85d63731c7b`。

| 计时范围 | 中位数 | P95 | P99 |
| --- | ---: | ---: | ---: |
| 最后一条事实到达服务端至 Query 首次可见 | 777 ms | 1,386 ms | 1,735 ms |
| 本轮开始生成事实至 Query 首次可见 | 4,283 ms | 4,601 ms | 5,474 ms |

日志中 `fixed` 表示首次长测，`deadline` 表示重测。仅后者达到参考样本量。按[完整复测命令](causality.md#模拟与验收)运行，分别评估两段时延。前者在该环境下满足 P95 不超过 5 秒的检查条件。该结果不涵盖默认非阻塞模式、物理跨机网络和真实训练开销。

为防止线程退出后复用旧代际，原生 SDK 读取当前线程身份时重新查询进程文件。相同 Linux 环境下每轮 10,000 次、共五轮的单函数测量中，中位数从 625 ns 增至 2,042 ns，P95 从 1,417 ns 增至 4,042 ns，峰值 RSS 从 3,068 KiB 增至 3,204 KiB。灰度时需要单独测量回调负载、队列丢失和端到端训练影响。
