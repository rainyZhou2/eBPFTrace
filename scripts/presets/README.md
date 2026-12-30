# 生成部署配置并验收首份报告

在仓库根目录使用 Python 3.9+ 和同版本 Linux `etrace`。命令只依赖 Python 标准库。每次生成使用新的目录，按角色分发 `inventory.json` 和本角色的 YAML。配置按 JSON 形式写入 YAML 文件，保留环境变量占位符。请用只读挂载保护文件，限制所有者为 root 或服务账户，禁止组和其他用户写入。本地 Agent 还会核对配置所在目录的属主和写权限，要求配置文件为单链接的普通文件。路径禁止经过符号链接或使用 `..`。每个配置文件上限 1 MiB。发布更新时先在同目录写入权限为 `0600` 的新文件，再原子替换并重启 Agent。

## 选择采集范围

| preset | 默认 off-CPU 采样 | Linux 每秒事件预算 | 采集范围与首份报告的目标 |
| --- | ---: | ---: | --- |
| `doctor` | 本地直接采集 | 无后端 | 30 秒，最短等待 1 ms，慢事件 20 ms，最多 4 层唤醒链，输出 HTML |
| `cpu` | 10% | 5,000 | 基础探针及内存回收，优先选择带原始引用的 off-CPU 观测，也接受 Linux 事件 |
| `gpu-training` | 10% | 10,000 | 基础探针、NVIDIA 驱动、UVM，接入 CUPTI、PyTorch、NCCL 和 Flight Recorder，选择 CUPTI 活动 |
| `nccl` | 5% | 5,000 | 基础探针、NVIDIA 驱动、TCP，选择跨主机且 rank 不同的同一次集合操作 |
| `inference` | 5% | 2,500 | 基础探针、epoll、NVIDIA 驱动，接入 CUPTI 和工作负载阶段，选择请求或框架观测 |
| `sdk-only` | 关闭 | 关闭内核采集 | 只接收工作负载和 PyTorch SDK 事件，选择应用观测 |

基础探针允许调度明细、cgroup 配额、futex 与块 I/O。Linux 配置启用自适应授权，实际激活状态以能力心跳为准。off-CPU 每秒收集，采样下限 1%，表中采样比例也是策略上限。GPU 配置还采集主机侧启动信息，上限 20,000 次/秒。Linux 事件预算不代表 SDK 总吞吐。主机启动记录不能证明设备执行。详见[能力和验证范围](../../docs/capabilities.md)。

单机检查不需要后端、令牌、队列或租约。安装检查会对检查进程执行 1 秒采集，验证能生成临时 HTML 并自动清理。完整 30 秒报告由生成的脚本写入当前目录。使用具备 BPF 权限的账户，在私有目录中执行。

```sh
python3 -m scripts.presets render doctor --out local-check
python3 -m scripts.presets smoke --dir local-check --role doctor
(cd local-check && ./doctor.sh)
```

## 无后端采集与验收

工具包安装的二进制若命名为 `etrace-tool`，把下列 `etrace` 换成该名称，并给 Python 命令设置 `ETRACE_BINARY`。使用已授权的 Linux BPF 服务账户、宿主 PID 与宿主 procfs。先核对 PID 所属作业尝试。单次录制和常驻会话对同一 PID 互斥，全机录制独占主机。一次性采集可直接执行以下命令。

```sh
etrace doctor -pid 12345 -duration 30s -o wait.html --bundle wait.etrace
etrace record --pid 12345 --job train-42.1 --duration 60s --out run.etrace
etrace inspect --input run.etrace --verify
```

`doctor` 报告和证据包共享一次采集。新包排他创建，已有报告仍遵循原有覆盖规则。用 `record --require-source linux` 将 Linux 探针设为启动前提，`--all` 仅允许全机 CPU 采集。目标代际变化或用户中断时检查包内的缺口与 `interrupted` 标记。

### 本地常驻

| 预设 | 普通采样上限 | Linux 事件/秒 | 额外来源 |
| --- | ---: | ---: | --- |
| `local` | 10% | 2500 | 无 |
| `local-low-overhead` | 5% | 1500 | 无 |
| `local-training` | 5% | 1500 | GPU 主机等待和训练 SDK |
| `local-inference` | 5% | 1500 | GPU 主机等待和推理 SDK |

四种本地预设均禁用自动追采、用户栈与 GPU launch，最短等待 2 ms，唤醒链 1 跳。采栈在切出时限速，普通和 Trace 事件分别使用上限与独立突发余量。普通采样率不能代表 Trace、SDK、事实流或 Rank 的覆盖率。

```sh
python3 -m scripts.presets render local-low-overhead --tenant lab --job train-42.1 \
  --target node-a=12345 --out local-42
etrace agent --local --config local-42/local-node-a.yaml --check-config
etrace agent --local --config local-42/local-node-a.yaml
```

在另一终端使用有权访问控制套接字的身份执行。烟测会检查生成文件与清单一致、运行中 Agent 的作业作用域、内核和按需启用的 SDK 套接字。修改过 YAML 后单独使用 `--check-config` 与 `status` 复查实际设置。

```sh
python3 -m scripts.presets smoke --role local --node node-a --dir local-42
socket=/run/etrace/train-42.1/control.sock
etrace capabilities --socket "$socket"
etrace status --socket "$socket" --job train-42.1 --format json
etrace top --socket "$socket" --once
etrace snapshot --socket "$socket" --before 120s --after 15s --out incident.etrace
etrace inspect --input incident.etrace --verify
```

### 控制与权限

控制目录由服务账户所有，默认 `0700`，套接字默认 `0600`，预设仅允许 UID 0。若以其他账户运行，调整 `control.allowed_uids`。需要组访问时，配置 `control.group` 为授权的数字 GID，目录 `0710`，套接字 `0660`，逐个将运维 UID 加入允许列表，父目录需允许该组遍历。目录禁止组写入。SDK 使用单独的 `facts.sock`，工作负载需具备路径和套接字访问权限，发送进程还要通过凭据校验。配置、日志、栈地址、Trace 和包文件按敏感数据管理，勿向普通分析账户授予 BPF 权限。

控制通道使用 Linux AF_UNIX/SOCK_SEQPACKET，每连接一次请求。报文为四字节网络序长度和最多 65536 字节的 UTF-8 JSON 对象。服务端验证 SO_PEERCRED。请求固定含 `version=1`、`op`、`request_id`。请求 ID 为 1–128 个英文字母、数字、下划线或连字符。先请求 `capabilities`，其余操作携带返回的 `job`、`capture_id`、`generation`。PID 代际不匹配时重新核实授权。CLI 自动完成握手。服务端不接收输出文件名和命令。

| op | 业务字段与结果 |
| --- | --- |
| `status`、`top` | 采集状态、各区字节数、丢失计数及上个聚合区间累计等待最高的 10 个线程 |
| `snapshot` | 非负整数 `before_ms`、`after_ms`，前窗不超过历史配置，后窗最多 300000 ms |
| `start-capture` | `profile=baseline`、`ttl_ms` 为 1–300000、`events_per_second` 为调用方接受的预算上限。只固定当前已授权的基线流，禁止更换进程、启动其他探针或超出预算 |
| `get-status`、`read-result` | 使用 `incident_id`、修订号 1。状态包括 pending、publishing、published 和 failed。已发布的只读文件通过 SCM_RIGHTS 交给客户端，客户端验证后本地排他创建 `0600` 文件 |
| `cancel` | 指定 `incident_id` 撤销待发布的固定窗口，已发布文件保留。省略该字段撤销本地增强授权 |

`start-capture` 立即返回 `incident_id`。同一请求 ID 与相同参数在固定或已发布期间可重试。修改时窗或预算须使用新 ID。下列后三个命令按实际需要选择，`incident` 取首条命令返回值。

```sh
etrace start-capture --socket "$socket" --job train-42.1 --profile baseline \
  --ttl 15s --events-per-second 1500 --request-id case-345
etrace get-status --socket "$socket" --incident-id "$incident"
etrace read-result --socket "$socket" --incident-id "$incident" --out case-345.etrace
etrace cancel --socket "$socket" --incident-id "$incident"
```

`snapshot` 会等待封包，超时后凭 stderr 中的事件 ID 继续读取。客户端中断不会自动删除服务端现场。检查 `partial`、缺失源与实际可回看时长。默认退出码 0 允许部分结果，`--require-complete` 遇到部分包返回 5。其他新命令错误类别为 1（I/O 或内部错误）、2（参数或配置）、3（能力或授权）、4（资源或超时）、130（用户中断）。

### 同机多进程准入

启用离线静态授权时，请同时核对[授权策略与回收步骤](GRANTS.md)。

本地常驻与完整远端 Agent 可在顶层增加 `host_budget`。省略该段保留原有行为。先由服务账户在宿主机预建 `0700` 私有目录，使用支持 `openat2` 和文件锁的 Linux 本地文件系统。仅用于运行时预算时可使用 `/run` 下的 tmpfs。启用静态授权时必须使用持久化目录，保留授权消费记录，避免重启后重复使用。每个参与者都必须挂载该主机的同一个目录，使用相同 UID。路径不可含符号链接。运行中禁止替换目录、清理持有文件或让工作负载写入该目录。

以下数值用于说明两个实例如何分配容量，部署时需按目标机器实测调整。

```yaml
host_budget:
  directory: /run/etrace/host-budget
  capacity:
    events_per_second: 4000
    export_bytes_per_second: 1048576
    write_bytes_per_second: 5242880
    rss_bytes: 671088640
    map_bytes: 150994944
    cpu_millis: 200
    bpf_cpu_millis: 50
  reserve: {cpu_millis: 20, rss_bytes: 67108864}
  fixed: {cpu_millis: 10}
```

`capacity` 七维均需显式正值。所有参与者的 `capacity`、`reserve` 和 `fixed` 必须一致。每台机器只计一次保留量和固定成本。每个实例另计可选的 `base` 开销，字段与容量相同。CPU 与 BPF CPU 单独计量，1000 毫核相当于平均占用一个核心。本地实例按 `causality` 的事件率、CPU、RSS 和 Map 上限及 `limits.write_bytes_per_second` 的总写入率准入。上述预算可容纳两个各自预留 1500 事件/秒、50 毫核、15 BPF 毫核、256 MiB RSS、64 MiB Map、2 MiB/s 本地写入的实例。请在各实例明确设置这些上限。

完整远端模式需在 `base.write_bytes_per_second` 预留 Spool 写入量。静态事实源另按 `causality` 上限计费。开启动态控制时改用包含常驻会话的 `control.session_budget` 六维上限整体预留。开启双目的端还需计入 `archive_and_forward.write_bytes_per_second`。

启用整机预算后，远端 Agent 的普通 Off-CPU 源要求设置 `base` 七项和每个源的 `policy.enabled=true`。先在目标宿主执行 `etrace agent --check-config --config <配置路径>` 核对下列条件。

- 每个源取初始与策略的 `max_events_per_interval` 较大值，除以采集间隔秒数，再与 `policy.target_event_rate` 取较大值并向上取整。每源至少 2 次/秒，合计不得超过 `base.events_per_second`。在内核里为带 Trace 的等待单独分出四分之一速率，向下取整且至少为 1，其余给普通等待。两个桶限制采栈准入，允许短时突发。原始调度命中、GPU launch 和 SDK 流量须另测。
- 进程 CPU 取所有源 `policy.max_cpu_ratio` 的最大值。各源 BPF CPU 取自身 `policy.max_bpf_ratio`。两者都要大于零。换算为毫核向上取整后，核对进程值和各 BPF 对象的合计值是否分别落在 `base.cpu_millis`、`base.bpf_cpu_millis` 内。
- 各源均分 `base.map_bytes`，向下取整。`state_store=auto` 在此模式下使用有界哈希表，显式要求 `task_storage` 会被拒绝。配置检查读取 BPF 对象规格和本机 possible CPU 数，核对可用的最低配置。实际加载前对每个候选对象再次计量，固定开销或最小哈希表无法容纳时拒绝加载。

上述 CPU 阈值用于策略调节。Map 字节为启动前估算。远端整机准入仍按申报量核算 RSS、出口和 Spool 写入率，需配合文件系统、网络和容器限额，在目标机器测量峰值及 BPF 执行时间后再扩大范围。

目录内最多同时登记 256 个实例，锁等待上限 250 ms。先登记后启动，退出排空后释放。异常退出后下次扫描回收已失效的登记。配置冲突、活跃登记损坏或锁超时均拒绝准入。调整公共容量前先排空全部参与实例。回滚可移除配置后重启。未加入的 Agent、一次性录制和其他进程不受这项协作式预算控制。

本地 `status` 的 `host_budget` 约每秒更新。逐维取各持有者申报与观测值的较大值，报告合计、占用最高的维度、当前比例和最近 10 秒、60 秒内已采样比例的平均值。检查 `samples` 确认有效样本数。`limited=true` 触发原有降载逻辑。实测包含本地进程 CPU、可用时的 BPF CPU、RSS、Map 估计和记录器写入量。BPF 计时不可用时仍保留申报额。事件率与网络出口使用申报值。新配置先在一台节点核对启动拒绝、压力降载、进程重启回收和业务延迟，再逐批扩大。

### 容量、恢复与卸载

每个本地实例只绑定一台主机的一个作业尝试和一个目标。多进程使用不同状态目录和控制路径，按同一主机的合计额度分配，不把每实例上限当成节点共享额度。默认私有目录 `/var/lib/etrace/local/<tenant>/<job>` 独占使用，WAL 共 128 MiB、历史 512 MiB、封包工作区 512 MiB、已发布包 2 GiB、空闲保护 1 GiB，合计 4.125 GiB，另留文件系统开销与隔离区空间。历史目标 300 秒按容量裁剪，单段 8 MiB 或 5 秒轮转，最多 2 个同时固定的窗口。已固定字节属于历史区。归档默认保留 72 小时，需长期保留的事件及时另行备份。

先灰度一个目标，检查 `etrace_recorder_bytes`、`etrace_recorder_retained_seconds`、`etrace_recorder_gap_total` 与 `etrace_local_capture_total`。写入预算默认 2 MiB/s。事实积压时暂停部分普通批次并降低 Linux 事件速率，缺口保存在封包中。BPF 运行时间不可测时按未知处理。若持续丢失，应降采样、降低事件上限或按实际磁盘吞吐重新分配预算。磁盘余量不足时保护性停止。

停止前先读取需要保留的包，向 Agent 发送 SIGTERM 并等待退出。紧急时由服务账户在受控目录创建仅所有者可写的普通文件 `/run/etrace/<job>/freeze`，触发停止并阻止重新启动。复核原因与授权后再移除该文件。同一目标代际用原配置重启可继续排空遗留 WAL。新 PID 或新作业尝试应重新生成配置和独立状态目录。单机盘损毁需从外部备份恢复。卸载时停用服务管理器中的自动拉起，确认进程和套接字已退出，归档并验证现场后按留存策略清除对应作业的配置、状态目录和运行目录。回滚到原远端模式使用原配置启动，不把本地状态目录作为远端 Spool 使用。

## 配置服务

每次作业尝试使用独立 job。下列命令中的 PID 需要替换成 Agent 所见、已启动的宿主进程 PID。单机使用一次 `--target`，NCCL 至少需要两台主机。每份清单支持每台主机一个目标，最多 256 台。多进程任务需要分开管理每个进程的套接字与 Agent 生命周期。

```sh
python3 -m scripts.presets render nccl --tenant research --job train-42 \
  --target node-a=2156 --target node-b=4162 --cluster analytics --out deploy-42
```

`--cluster` 指定已配置的 ClickHouse 集群，使用复制表和分布式表。省略时创建普通 MergeTree 表，单机模式存在数据单点。生产环境需自行部署跨故障域的存储、Keeper、Kubernetes 控制面与服务副本，使用稳定的 TLS 服务入口并验证故障切换。生成命令不会创建基础设施。

| 角色 | 运行条件 |
| --- | --- |
| migrate、Collector、Query、Graph Worker | 分别注入 `CLICKHOUSE_ADDR`（原生 TLS 地址，如 `db.internal:9440`）、`CLICKHOUSE_USER`、`CLICKHOUSE_PASSWORD`，挂载 `/keys/clickhouse-ca.pem`。仅迁移账户需要 DDL 权限。数据库为 `etrace` |
| Collector、Query | 各自挂载与服务域名匹配的 `/keys/server.pem`、`/keys/server.key`。分别监听 gRPC 4317、HTTPS 8443 |
| Agent、Collector | 按目标声明顺序分配独立高熵密钥 `ETRACE_INGEST_TOKEN_0`、`ETRACE_INGEST_TOKEN_1` 等。Collector 持有全部，Agent 只拿本机密钥。Agent 设置 `ETRACE_COLLECTOR` 为 `host:4317`，挂载 `/keys/ca.pem` |
| Query、报告验收端 | 设置独立的作业只读和写入密钥 `ETRACE_READER_TOKEN`、`ETRACE_WRITER_TOKEN`。烟测还需 `ETRACE_QUERY_URL=https://query.internal:8443` 及 `/keys/ca.pem`。只读报告检查只需读密钥。追踪后端使用同一存储 |
| Collector、Graph Worker | 在同一命名空间挂载标准 ServiceAccount 的 token、namespace、ca.crt，保留 `KUBERNETES_SERVICE_HOST`、`KUBERNETES_SERVICE_PORT`。授予命名空间内 coordination.k8s.io 的 leases 资源 get、create、update 权限。检查端需要创建 SelfSubjectAccessReview。每个 Worker 设置唯一 `ETRACE_WORKER_ID`。租约 30 秒，API 超时 2 秒，轮询 1 秒，任务预算 30 秒 |

Agent 独占持久目录 `/var/lib/etrace/<job>/spool`，原始队列和事实队列各有 512 MiB 限额，另为元数据、丢失记录和临时文件预留空间。按实际中断窗口压测容量。存储新表的原始事件、采样和 span 保留 7 天，事实 1 天，诊断 14 天。已有表的 TTL 需单独核对。诊断留存期间原始证据可能过期。

SDK 模式下预建 Agent 所有的 `/run/etrace/<job>`，允许目标组遍历且禁止组写入，例如 0750。Agent 通过 pidfd 绑定发送进程并校验其凭证。目标退出后需重新生成配置、重启对应 Agent。应用侧配置 `ETRACE_JOB_ID`、`ETRACE_HOST_ID`、`ETRACE_FACT_SOCKET=/run/etrace/<job>/facts.sock` 和实测时钟误差，按[接入指南](../../docs/causality.md)启用真实 SDK。GPU 目标需要先加载 CUPTI，训练和 NCCL 还需加载 NCCL。只向 Agent 分发采集密钥。

### 同时归档与远端交付

完整构建支持在远端 Agent 配置中显式开启双目的端。沿用上面的远端 TLS、Exporter、Spool 和探针配置，只在选定作业的静态 Agent 增加以下段。省略此段或设置 `enabled: false` 保留原有交付行为。工具构建和 `agent --local` 不加载此段。

```yaml
archive_and_forward:
  enabled: true
  tenant: research
  state_dir: /var/lib/etrace-mirror/train-42
  queue_bytes: 33554432
  wal_bytes_total: 33554432
  archive_interval: 60s
  history_bytes: 536870912
  archive_bytes: 2147483648
  write_bytes_per_second: 2097152
  free_space_floor: 1073741824
```

预建受控父目录，状态目录由 Agent 独占且权限为 `0700`，必须与远端 Spool 使用互不嵌套的绝对路径。建议使用不同文件系统和独立磁盘额度。配置的租户应与 Collector 为该身份绑定的租户一致。校验 `causality.job_id`、`causality.target_pid` 与唯一的 off-CPU 目标一致，若启用 SDK，`sdk_peer_pid` 也必须匹配。禁止同时开启动态会话管理。先用 `etrace agent -config agent.yaml -check-config` 检查，再在一台节点灰度。任一目的端启动配置非法时拒绝启动，运行中 Collector 失联不切换计划所有者。

普通批次、事实和计划回执在写入远端 Spool 前向独立内存队列提交一次，最多 4096 条，按队列与在途字节合并限额。入队等待锁最多 2 ms，超限丢弃本地副本，远端仍尝试持久化。每条记录在本地 WAL 与历史提交后才计入已归档。两条路径独立确认，远端重试不会重写本地历史。远端是唯一计划所有者，本地不签发计划、不复用网络凭据、不开控制套接字。触发批次与周期到期时固定最近一个 `archive_interval` 窗口，默认 60 秒，允许 1–300 秒。窗口可重叠，不能跨包累加等待。已封包结果在 `state_dir/incidents/`，按本地文件权限读取。

通过现有 Agent 指标端口检查 `etrace_agent_mirror_queue_bytes`、`etrace_agent_mirror_accepted_total`（内存接收）、`etrace_agent_mirror_archived_total`（历史记录，含分片）、`etrace_agent_mirror_published_total`（封包数）、`etrace_agent_mirror_lost_total` 和 `etrace_agent_mirror_failures_total`。分别检查远端队列、重试和确认指标。进程异常退出可能丢失尚未提交的内存副本。停止时先关闭输入，最多再用 500 ms 取出待写记录，正在进行的磁盘操作另受服务关闭时限约束。未发布的固定窗口在重启后继续处理。崩溃或写入失败保留 `.forward-active` 标记，下次启动的归档会标记 `previous_delivery_uncertain`。回滚前检查两端积压和未发布窗口，保留状态目录并关闭双目的端开关。若要改为本地控制，应先撤销远端计划、停止原 Agent、确认探针卸载，再以新作业代际和独立目录授权。

本地持久队列和历史 WAL 共用 `wal_bytes_total`。默认 32 MiB 中的 16 MiB 留给历史提交，其余由三条本地持久队列分配。监控 `etrace_agent_mirror_durable_total`、`etrace_agent_mirror_pending_bytes`、`etrace_agent_mirror_oldest_ms`、`etrace_agent_mirror_persistence_failures_total` 和 `etrace_agent_mirror_quarantined_total`。内存接收按提交请求计数，落盘和进入历史按分片计数，封包按文件计数。不能直接相减估算丢失。持久化失败或隔离计数增长时，暂停扩大灰度，保留原有目录，核对空间、挂载、权限、租户及进程代际。缺口消除后再恢复采集。

## 启动与验收

各角色在自身环境运行，启动前可追加 `-check-config` 检查配置。迁移只执行一次。Query 的 `-check-storage` 要求关闭自动迁移，通过只读查询检查关键表和列。

```sh
etrace migrate -config deploy-42/migrate.yaml
etrace query -config deploy-42/query.yaml -check-storage
etrace collector -config deploy-42/collector.yaml
etrace query -config deploy-42/query.yaml
etrace graph-worker -config deploy-42/graph-worker.yaml
etrace agent -config deploy-42/agent-node-a.yaml
etrace agent -config deploy-42/agent-node-b.yaml
```

管理端口只绑定回环地址。Agent、Collector、Query、Worker 依次为 9431、9432、9433、9434。请在相应的网络和进程命名空间内执行检查。每台 Agent 均须单独通过。

```sh
python3 -m scripts.presets smoke --dir deploy-42 --role collector
python3 -m scripts.presets smoke --dir deploy-42 --role graph-worker
python3 -m scripts.presets smoke --dir deploy-42 --role query
python3 -m scripts.presets smoke --dir deploy-42 --role agent --node node-a --html node-a.html
python3 -m scripts.presets smoke --dir deploy-42 --role agent --node node-b --html node-b.html
python3 -m scripts.presets smoke --dir deploy-42 --role report --diagnose --html report.html
```

每个检查输出一行 JSON，失败返回非零。HTML 文件必须是新路径。检查覆盖角色配置、就绪状态、proc、BTF、cgroup v2、GPU 设备和进程库映射、SDK 套接字及协议能力、内核同步、TLS、关键列、Lease 权限和 Query 越权拒绝。时钟失败时先核对宿主机 NTP/PTP 和内核同步标志。GPU 缺失、CUPTI 未加载、BTF 不可读或数据库不可访问都应在对应角色修复后重查。

`report` 默认只检查访问控制。添加 `--diagnose` 才会从最近一分钟内的真实事件选取目标并创建诊断。保持负载活跃，等待事件送达后执行。检查固定发布版本回读图节点，对 off-CPU 额外验证原始记录。NCCL 还核对来源、组、成员代际、序列命名空间、序号和操作。若目标页截断或缺少匹配事件，检查会失败，请检查投递、授权和当前工作负载。可解释的 `PARTIAL` 只证明报告链路可用，仍需查看返回的证据状态、缺口和建议。单项检查成功不能代替全角色验收或设备覆盖证明。

升级时先迁移，再灰度 Collector、Query 和 Worker，最后切换 Agent。观察拒收、丢失、队列、时钟和租约续期。回滚先停新 Agent，保留队列、扩展列、发布记录与租约，按相反顺序恢复上版二进制和配置。旧版本不解析新引用时仍可查询历史诊断。详见[可靠性约束](../../docs/reliability.md)。

`make test-presets` 使用 Linux 构建镜像验证配置和检查逻辑。`make test-presets-e2e` 另需 Docker、OpenSSL、Python 3 和本地可用的 ClickHouse 24.8、kindest/node:v1.35.0 镜像，在隔离网络启动临时 etcd、Kubernetes API、ClickHouse 和四个服务，验证 SDK 事件、图版本及 Lease 发布。若测试内核时钟未知，要求心跳和安装检查一致地报告降级。在专用 Linux 测试机可用 `ETRACE_PRESET_TEST_PROFILE=cpu make test-presets-e2e` 改为采集测试进程的真实等待，校验原始 PID 和非空阻塞栈。此模式共享宿主 PID 命名空间，仅增加 BPF 和 PERFMON 能力，不能在不受控的共享主机运行。GPU 和跨节点故障演练需在对应环境执行。

### 临时录制加入整机预算

`record` 和 `doctor` 均可传入 `--host-budget /etc/etrace/standalone.yaml`。文件内容为常驻配置中 `host_budget` 对象本身，目录和文件必须由当前账户或 root 控制。所有参与者共用相同的账本目录、capacity、fixed 和 reserve。每个临时进程还要在 base 中明确给出事件、CPU、BPF CPU、RSS、Map、写入六项正额度。同时开启 Linux 事件时在该份额内划分事件率、Map 与 BPF 预算。预算模式下 doctor 只允许本地符号化，远端 Agent 要求 gRPC 出口。

采集时每秒读取进程 CPU、RSS 及 /proc/self/io，写入取逻辑和物理增量的较大值。网络计量含应用层 gRPC 重试的请求体，不含 TLS 和网络协议开销。容量规划需另留余量。超过整机预算立即降采，健康满 10 秒恢复，连续超限 10 秒或内存超限时停采。临时录制将撤回记入包内缺口，远端实例在限流时退出就绪并暴露 etrace_agent_host_budget_limited。账本是参与者之间的协作限额，仍需宿主机资源控制和独立 BPF 统计。

先在单机启用并对照负载、丢失和撤回记录。回滚前停止新申请、排空所有参与者，再撤下预算参数，保留现有 WAL 和消费记录。

### 发布与回滚合并包

在受信作业域预建一个专用 Kubernetes Lease。仅给发布者授予该对象的 get 和 update 权限，读者只有 get。独立固定对象 UID，在 `etrace.io/merge-scope` 注解写入作用域 JSON 的规范化 SHA-256。作用域只包含 `tenant`、`job_id`、`run_id` 与 `inventory_digest`，值来自受信清单。规范化采用 `scripts.presets.allocation.digest`。不要与采集授权账本共用 Lease。

先将不可变合并包按 `<archive_id>.etrace` 发布到 2 至 4 个独立的只读挂载目录。每份副本都必须可用且有独立文件身份才能更新指针。运维侧负责跨故障域复制、挂载超时、所有权及保留期。不同 inode 无法证明物理隔离。

```sh
python3 -m scripts.presets revision --name "$LEASE" --uid "$UID_PIN" \
  --scope /etc/etrace/run-scope.json --binary /opt/etrace/bin/etrace \
  --replica /srv/evidence-a --replica /srv/evidence-b --operation /run/etrace/update.json
```

操作文件只包含 `action`、`request_id`、`generation` 与 `archive_id`。初次用 `publish` 和数字 0。后续提交带上当前发布代次和新的请求标识，新修订的父摘要须匹配历史最高修订。使用 `rollback` 只能切回上一活动包，保留最高修订和递增代次。写入超时先读回，只有同一代次、请求及内容可安全重试。资源版本冲突或 UID 变化必须重新核对。保留历史包、清单、回执和父链，禁止通过删除 Lease 重置代次。

去掉 `--operation` 可查询当前指针并选择通过校验的副本。使用方读取时再次固定输出的 `active.archive_id`，同时保留 `PARTIAL` 及原始证据限制。并发切换、所有副本损坏或控制面不可用时显式失败。需要脱网复核时应使用先前固定的包及摘要，并注明历史版本。
