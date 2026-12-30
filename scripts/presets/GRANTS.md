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

## 使用 Kubernetes Lease 的动态调剂

此模式面向启用了 `static_grant` 的本地常驻 Agent。调剂者与独立监督进程使用同一套授权清单和 Linux 探针时限。它们通过指定 UID 的 Kubernetes Lease 协作。不要同时使用静态签发和动态签发管理同一批额度。现有 Collector、Fleet 会话和没有启用监督的单机 Agent 不自动加入这个额度域。

### 准备权限与账本

1. 使用前述完整 JSON 清单。所有调剂者必须使用同一份不可变清单、同一命名空间及同一个主 Lease UID。为每个调剂者实例分配新的 `holder`。调剂和监督进程读取集群内 ServiceAccount 的证书、令牌与命名空间。两者都要提供私有、受信且有界的校时文件，沿用 Agent 的 `chrony` 或 `ptp` 格式。超过 30 秒或误差与绝对偏移总和超出清单上限会拒绝授权。
2. 管理员预建空的 `coordination.k8s.io/v1` Lease，例如 `etrace-grants`，为其设置 `etrace.io/grant-inventory` 注解。值取 `scripts.presets.allocation.digest` 计算出的清单摘要。对每个绑定另建一个空回执 Lease，名称取 `scripts.presets.grant_leases.receipt_name(主UID, binding_id)`。记录所有对象的实际 UID。运行时禁止自动创建、删除或替换这些对象。删除后按原名重建会触发 UID 校验失败。
3. 用 namespace Role 的 `resourceNames` 限制调剂者只能 get/update 主 Lease、get 对应回执。监督者只能 get 主 Lease、get/update 自己的回执。仅授权可见整个额度域的受信节点管理员读取主 Lease，其中含活跃许可的元数据。禁止给工作负载挂载这些凭据。每个绑定只部署一个监督者，使用同一台宿主的持久私有目录及同一进程命名空间。
4. 账本保存在 `etrace.io/grant-ledger` 注解中，每次更新携带原资源版本，校验成功应答和写入内容。单条账本最多 192 KiB，等待集合最多 1,024 个绑定。容量不足或冲突时整次拒绝。清单变更前，先撤回全部许可、核对回执并隔离旧签发者，然后切换到新 UID 和更高的分配代际。保持宿主消费账本，确保新许可的 fence 超过已消费值。

```sh
python3 -m scripts.presets lease --name etrace-grants --uid "$LEDGER_UID"
python3 -m scripts.presets lease --name etrace-grants --uid "$LEDGER_UID" \
  --inventory allocation.json --clock clock.json --operation operation.json
```

### 持有者与额度操作

`operation.json` 为受信的单条命令。首条采用 `{"op":"claim","holder":"issuer-a","term":1,"sequence":1}`。每次成功写入后全局 `sequence` 递增 1。丢失应答时按原始命令重试，重复提交不延长原期限。若其他写入已领先，重新读回账本后核对结果。命令保留上述四个字段，按下表补充其余字段。

| 操作 | 约束 |
|---|---|
| `claim` | 旧持有者最后一次脉冲满 15 秒并超过两倍校时误差后，新持有者更换身份并增加一代 `term`。接管操作将旧许可全部标记为撤销，继续保留资源 |
| `renew` | 当前持有者建议每 5 秒续约。所有新提交均更新持有者脉冲。续约不延长已经发出的许可，许可到期后需撤销、释放并重新申请 |
| `allocate` | 添加 `requests` 告警数组。先扣除全部现有预留，再按静态模式的故障域隔离和加权轮转规则选择。单张许可的有效窗不超过清单窗口与 `max_ttl_seconds + 5` 秒 |
| `revoke` | 传入 `binding_id` 及原 `grant_id`。提交撤回状态后仍扣减原有全部资源 |
| `release` | 同时传入 `binding_id`、`grant_id` 和预先记录的 `receipt_uid`。独立读取回执，核对主 Lease UID、主机启动代际、绑定代际、许可 ID 和 fence。仅在已撤销且观察到监督者的退出回执后释放。超时本身不能释放 |
| `rebalance` | 添加 `from_cluster`、`to_cluster`、正整数 `slots` 和七维正整数 `resource_vector`。转出方须保留正的容量并覆盖全部存量预留。任一维失败时都不更新。父上限、机架与租户隔离保持不变 |

### 独立监督和强制撤回

在 Agent 的受信 JSON 配置中，为 `static_grant` 增加 `"lease_uid":"主 Lease 的实际 UID"`，使用服务账户独占的 0700 目录存放许可、锁和监督日志。监督者启动并管理自己的 Agent 子进程，替换这个绑定原有的直接启动命令。使用绝对路径。启用前先检查配置和授权挂载。

```sh
python3 -m scripts.presets grant-watch --name etrace-grants --uid "$LEDGER_UID" \
  --receipt-uid "$STOP_UID" --clock /run/etrace/clock.json \
  --agent /usr/local/bin/etrace --config /etc/etrace/local.json
```

监督者每 500 ms 检查授权，按本机单调时钟发布最多 3 秒的有效脉冲。启用监督的 Agent 会拒绝普通许可、过期脉冲和其他 Lease 的脉冲。一次消费仍由本机持久账本约束，Linux 探针同时检查计划的单调截止。API 分区、时钟失效、显式撤销或许可过期时，监督者先原子写入撤销标志，然后停止自己的子进程。2 秒未退出时强制结束该子进程。观察退出并写入本地日志后才可向专用 Lease 写回执。重新启动基础采集会有短暂间断，强制退出前未同步的记录可能丢失。监督者意外退出后若无法确认旧进程状态，禁止重启发放或自动释放。必须核实进程和内核探针，再由管理员按恢复流程处置。

回滚时先保持续约，撤回并释放现有许可。核对各宿主退出回执、积压数据及剩余时窗，再停用调剂者和监督者。保留旧账本和回执。真实 API 回归可运行 `bash test/presets/run-grant-leases.sh`，使用隔离的 Kubernetes API、etcd 和可暂停的测试子进程。该回归不验证生产 BPF 探针、真实校时精度或多机架断网。

### 远端和 Fleet 的静态许可

在远端 Agent 根配置增加下列可选字段。Collector 的计划、探针白名单、预算与会话租约继续生效。启用后，Agent 在真正切换探针前还须消费同一静态分配者发给该进程的许可。没有许可的会话可以保持基线。使用同一拓扑清单、受控下发和同一台机器的持久 `host_budget.directory`，账本目录由服务 UID 独占、权限 0700。下发者把签发输出中对应的文件原子安装为 `directory/<binding_id>.json`，不能以可写共享卷或符号链接发布。Agent 不会请求外部授权或续期。

```yaml
plan_permits:
  directory: /run/etrace/grants
  authority: ops
  tenant: lab
  site: west
  cluster_uid: c1
  rack: rack1
  domains: [power]
  topology_version: 5
  clock_file: /run/etrace/clock.json
```

Fleet 需开启多绑定 v2，租户和集群须一致。绑定 ID、attempt、generation 和进程出生时间取自核验后的请求。旧接口不能创建缺少身份的增强会话。若另有静态常驻自适应会话，还需给出 `resident_binding`、`resident_generation`、`resident_attempt` 和目标 PID。未指定许可时钟文件时使用会话的受信校时源，只有配置值的会话改查内核。授权误差须覆盖基础误差、实测误差和时差绝对值。资源核算包含会话的出口上限、宿主写入预留以及启用的本地归档写入预算。

通过 v2 status 的 `plan_permits_required`、拓扑版本与 `permit_scope_digest` 回读生效范围。摘要按 authority、tenant、site、cluster_uid、rack、domains、topology_version 的紧凑 JSON 数组计算。许可更换、撤销、身份变化和过期会停止追采，未完成的分配仍占据原时窗。远端接入仅支持静态方案。上面的 Lease 监督和释放协议仅覆盖受监督的本地实例。混布时需把未接入的采集器分离到独立配额，回滚前先冻结增强并确认撤回，保留本机账本。
