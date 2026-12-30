# 本地常驻 Agent 的静态追采许可

用于没有共享授权服务的部署。一次离线分配产生一个不可重叠的时间窗，对每个入选宿主机只签发一次增强机会。未获得许可的已配置节点仍可固定历史。所有参与节点均须启用本策略。省略 `static_grant` 会保持原单机模式，无法纳入这份并发保证。

## 发布边界

- 每个共享故障域仅允许一名受信分配者使用同一份持久账本。必须限制账本、受信清单、节点配置和分发通道的读写权限。清单由部署方从实际授权、进程和拓扑记录生成。告警输入只能引用已批准的绑定。文件摘要用于检测误配与损坏，身份信任来自受控分发、目录和文件所有者。
- 每个宿主机的所有本地 Agent 须共用同一个持久、本地、服务账户独占的 `host_budget.directory`。同一节点不能各自建立独立的额度目录或账本。容器使用受信宿主目录挂载。宿主机、启动 ID、PID 和进程出生时间需来自同一宿主视图。
- 分配者预留完整窗口，期间不借出未用份额。Agent 先持久化消费记录，再发布计划。崩溃、部分分发或探针加载失败可能浪费本轮份额。保留原始清单、账本、索引、许可和本地计划回执。禁止清空、回滚或并行复制账本后继续签发。账本损坏时冻结发放并从受信备份恢复，核对所有旧持有者已经退出。
- 此路径依赖可信有界校时、正常运行的控制线程及可撤销的 Linux 探针。若系统可能长时间挂起，或无法保证及时撤销，禁止自动重分配受影响额度，直到独立观察者确认旧探针已卸载。该路径不提供进程停止期间的内核级硬截止或跨站点动态借用。

## 生成许可

在受信工作目录下初始化一次权限为 `0700` 的 `ledger` 目录。分配时选择一个尚不存在的输出目录。

```sh
python3 -m scripts.presets allocate --inventory allocation.json --requests alerts.json \
  --ledger ledger --out issued-1
```

两个输入均为 UTF-8 JSON，各自最多 64 MiB。清单文件和上级目录必须属于 root 或分配器账户，禁止符号链接、硬链接和组或其他用户写入。使用正整数纳秒时间戳和保留整数精度的解析器。标识符限 1 至 128 个英文字母、数字、点、下划线和连字符，禁止单独的 `.` 或 `..`。

| 清单字段 | 约束 |
|---|---|
| `schema`, `authority` | `etrace.static-grants/v1` 与唯一签发域标识 |
| `allocation_epoch`, `topology_version` | 首次发放代际为 1，后续严格增加。拓扑版本为非递减正整数，站点、宿主、启动代际、机架或附加故障域变化时须增加 |
| `not_before_ns`, `not_after_ns` | UTC 半开区间。窗口至少 4 秒加两倍校时误差，至多 24 小时。新一轮不得早于上轮索引的 `next_ns` |
| `clock_error_ns`, `max_ttl_seconds` | 误差上限 1–1,000,000,000 纳秒，单次增强上限 2–300 秒 |
| `slots`, `resource_vector` | 全域槽位数 1–10000，及七维总量上限 |
| `clusters` | 每项包含 `site`、`cluster_uid`、`slots`、`tenant_slots`、`rack_slots` 和 `resource_vector`。各集群的槽位与各维额度之和不能越过父上限 |
| `domain_limits` | 所有额外故障域的标识到并发数映射，可为空对象。跨集群的同一电源或网络故障域使用同一个键 |
| `weights` | 可选的租户到权重映射，范围 1–64，默认 1 |
| `bindings` | 最多 100000 个授权进程。必须包含整个授权主机集合，作业份额按跨站点授权主机数计算 |

每份 `resource_vector` 明确给出 `events_per_second`、`export_bytes_per_second`、`rss_bytes`、`map_bytes`、`cpu_millis`、`bpf_cpu_millis`、`write_bytes_per_second` 七个有限正整数。CPU 单位为千分之一核。离线节点保留正的出口额度，按实际本地写入上限申请写带宽。每项绑定额度须覆盖 Agent 的完整会话预留。共享主机还须满足 `host_budget` 的总量、基础和保留预算。

每项绑定包含 `cluster_uid`、`host_id`、`boot_id`、`tenant`、`job_id`、`job_attempt`、唯一的 `binding_id`、`binding_generation`、`target_pid`、`process_birth`、`domains`、`resource_vector`。进程出生时间取宿主 `/proc/<TGID>/stat` 第 22 字段换算为启动后纳秒。`domains` 为至多 32 个域标识组成的数组。`rack` 缺失时归入站点内仅有一个槽的 `unknown`。同站点共用机架按较小的上限执行。

可由受信清单提供 `role`（默认 `affected`，独立对照为 `control`）、布尔 `distinguishes`、正整数 `gain` 和 `cost`。只选择已登记、与首个问题节点在同一故障类型和时间桶、机架不同且没有共同附加故障域的对照。作业上限取授权主机数除以 20 向上取整，最多 4 个。候选按租户加权轮转，优先等待轮次较长、能补足对照、能覆盖新机架和鉴别力较强的绑定。每个候选先核对全部额度，再一次扣减。

告警文件为至多 200000 项的数组。每项只能包含 `request_id`、`binding_id`、`cause_family` 和正整数 `time_bucket`。重复同一请求只处理一次，冲突副本会中止整次分配。索引 `index.json` 保留合并前的请求引用、拒绝计数、下一轮最早开始时间和每个获准绑定的文件名。先核对索引和身份，再由管理员原样分发对应许可文件，保留规范 JSON 字节，使用同文件系统上的原子替换。

## 节点启用与回滚

在现有本地配置上启用 `incident.enabled`、`causality.adaptive` 和 `causality.auto_followups`，指定获准的 Linux 探针与触发阈值。启用共享 `host_budget`。配置 `causality.clock_mode` 为 `kernel` 或使用受信 chrony/PTP 文件的 `file`。本地配置误差、实测不确定度和偏移绝对值之和须小于等于签发上限。仅配置预估时钟误差、采样过期或失去同步都会拒绝增强。

在相同配置中添加以下段落，替换为当前授权清单的值。所有节点均需保留该段落，无许可的节点不安装许可文件。

```yaml
static_grant:
  file: /var/lib/etrace/permits/node-a.json
  authority: ops
  site: west
  cluster_uid: c1
  rack: rack1
  domains: [power]
  job_attempt: a
  binding_id: binding
  topology_version: 5
  binding_generation: 34
```

文件及所在目录须由 root 或 Agent 服务用户管理，禁止组与其他用户写入、链接和路径穿越。核对域列表顺序与清单一致。启动前运行 `etrace agent --local --config local.yaml --check-config`。配置检查不会消费许可。Agent 在实际追采前再次核对授权范围、时钟和资源上限。有效时长取本地策略、建议计划、许可 TTL 和剩余窗口的最小值，并从窗口末端扣除校时误差和 1 秒撤回余量。单调时钟同时约束执行时间。

保留 `host_budget.directory` 下的 `static-grant-state.json` 和 `static-grant.lock`。控制进程重启时撤回未完成的计划。撤下或替换许可文件、校时失效、超压或执行 `etrace cancel --socket <路径>` 均可停止本轮增强。回滚时关闭自动追采、停发许可并核对最终回执和基础探针恢复。删除 `static_grant` 后须保证不会有遗漏的独立增强节点。

本地回归可执行 `python3 -m unittest discover -s test/presets -p test_grants.py` 和 Linux 构建中的 `etrace_tests --gtest_filter='StaticGrant.*:LocalPlan.*'`。实际并发、撤回延迟和业务负载仍需在隔离环境独立观测。
