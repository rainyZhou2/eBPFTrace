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

## 追采与预算

在已有 `configs/causality/agent.yaml` 的 `causality` 下添加所需字段。阈值为零表示关闭。无 SDK 的节点仅配置 Linux 等待阈值。`trigger_p99_ns` 使用最近一分钟内最多 100 条等待样本，满 100 条后按最近秩计算 p99，只将本身也超限的等待作为触发目标。

```yaml
causality:
  adaptive: true
  allowed_probes: [futex_sync, cgroup_quota, block_io, vm_reclaim, pthread_lock]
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

## 求解与恢复

普通窗口按事件身份和内容确定顺序。过大时优先读取目标、显式依赖，再沿资源和通信组查找邻近事件。显式依赖最多回溯八轮，资源关联最多四轮。关联键只用于缩小读取范围，求解器仍核对完整身份。超预算的结果标记为 `PARTIAL` 或截断，禁止把缺失前置条件当作零时延。

区间按开始时刻入窗，序号按发出顺序分配。对于窗口内的序号空洞，最多读取 512 条窗口外记录验证连续性。它们不能进入因果图。确认的投递损失按原区间影响对应窗口。生命周期最多回查前一天，能力受保留期及读取预算限制。历史版本缺少新增索引的行可参与普通窗口求解，旧数据的追溯和选择性查询可能不完整。

Worker 默认每批 8 个任务、任务预算 60 秒、最多尝试 5 次。超过预算、失去租约和收到停止信号都会中止后续求解或发布。存储调用仍受各自的连接与查询超时约束。首次求解失败可见 `RETRYING` 或 `FAILED`，已有发布版本时继续提供历史报告并检查 Worker 失败指标。租约按 TTL 的三分之一续约，提交前再次确认所有权。发布前固定输入快照，接管者核对摘要后重用。ClickHouse 写入与 Lease 提交分开进行，不能保证任意网络分区下的恰好一次交付。

`storage.options.fact_ttl_days` 默认 1，`diagnosis_ttl_days` 默认 7，范围均为 1–365。修改旧表 TTL 需要显式启用 `update_causal_ttl`。缩短保留期前先备份。升级时先执行 Collector 增量迁移，再部署 Worker、Query 和 Agent。滚动回退前先停自动触发，等队列排空并将 Worker 缩至单副本。保留新增表和列。旧版不理解子任务、重试及校准状态，未处理的任务应先在新版本处置。

## 模拟与可信度

Worker 的 `references` 按 `diagnosis_id`、`revision`、`model` 和 `baseline_ns` 提供独立参考值。缺少可信基线时不计算相对延迟。Query 的 `simulation_calibrations` 支持旧的单事件格式和 `interventions` 列表，列表项使用 `source_instance`、`sequence` 和 `reduction_ns` 或 `capacity`。管理员提供 `observed_baseline_ns` 与 `observed_scenario_ns`，当前 `model_version` 为 1。HTTP 模拟只匹配同一租户、图版本和干预组合。固定 DAG 可请求上下界，可能改变调度次序的资源模型拒绝此类区间。

`persist_calibrations` 默认关闭。启用后，匹配的管理员配置会在首次模拟时写入独立记录，后续重启可按原作用域取回。缺失、歧义或验证未通过时不发布收益。关闭该开关并删除相应配置可停止使用存储校准。应用请求不能提交校准值。

设备空闲证据另用 `trusted_stall_socket` 和 `trusted_stall_pid`，要求同 UID、匹配的存活进程和独立套接字。Collector 还要求将对应的专用采集凭证加入 `fact_policy.coverage_tokens`。该令牌必须同时出现在已有 `tokens` 中。普通 SDK 套接字禁止提交 `DeviceStall`。求解器需要完整覆盖、关联两端的协议阶段、稳定设备及物理归属。缺失证据时返回未知。

## 无 GPU 验证

```sh
make test-causality-cpu
make test-clickhouse
ETRACE_KERNEL=1 test/e2e/causality/run.sh
test/e2e/causality/ha.sh
```

第一条包括普通构建、回放和标注案例、定时干预、Python SDK、断连恢复和双副本测试。第二条使用独立 ClickHouse 运行存储契约测试。原有 Make 目标会先移除名为 `etrace-ch` 的容器，只能在没有同名业务容器的测试环境运行。内核场景要求允许在隔离 Linux 环境加载 BPF。最后一条需要 Kind 与 kubectl。双副本场景只有一个 Keeper 和一个分片，验证复制及读取，未覆盖 Keeper 多数派丢失。Kind 验证 Worker 强杀后的接管。控制阶段由 SDK 发送，GPU、NCCL、RDMA 和生产负载仍需另外验收。

参见[压力对照](../benchmark/linux/README.md)、[求解器规模与标注结果](../benchmark/causality/solver-report.md)、[浏览器及告警测试](ui.md)。

### 2026-12-15 本地验证记录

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
