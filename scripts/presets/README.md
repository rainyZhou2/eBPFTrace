# 生成部署配置并验收首份报告

在仓库根目录使用 Python 3.9+ 和同版本 Linux `etrace`。命令只依赖 Python 标准库。每次生成使用新的目录，按角色分发 `inventory.json` 和本角色的 YAML。配置按 JSON 形式写入 YAML 文件，保留环境变量占位符。请用只读挂载保护文件，限制所有者为 root 或服务账户，禁止组和其他用户写入。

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
