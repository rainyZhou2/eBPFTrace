# Fleet 部署、验收与回滚

本页使用发行名和命名空间 `etrace`。[能力矩阵](capabilities.md)记录各类证据的边界。生产发布需保留目标环境的测试报告。

## 部署前提

1. 用当前源码构建 Agent、Collector、Graph Worker、Query 和 Operator 镜像。更新 [Operator 清单](../deploy/fleet/manifests/operator.yaml) 的镜像和 SDK 镜像参数，使用经过验证的版本。ClickHouse 原生 TLS 需要按当前 `vcpkg.json` 重新构建 builder。
2. 先部署 [CRD](../deploy/fleet/manifests/crds.yaml)、cert-manager 和 [Helm Chart](../charts/etrace/README.md)。准入配置使用 `matchConditions`，要求集群支持该字段。Webhook 只匹配请求注入的 Pod，dry-run 不创建 Secret 或成员记录。启用准入前确认服务端证书有效。
3. 限制控制命名空间写权限。Operator 在 `--agent-namespace` 查找同节点 Agent，使用该命名空间的 `ETraceCluster` 管理一个发行实例。每个发行实例只配置一个升级控制器和一个集群资源。默认的 Issuer 为 `etrace-ca-issuer`，客户端 Secret 为 `etrace-operator-client-tls`。自定义发行名、CA、Secret 或 Query 地址时同步修改清单。Operator 重启时重新加载根 CA。
4. 设置 `auth.existingSecret`，使 Operator、Agent 的 `control-token` 一致，并为摄取和 Query 分配独立凭据。启用 Agent TLS 和客户端证书校验。配置 `causality.evidenceGrants` 授权实际的 Job、Host、provider 和对应发送凭据。Linux 追采需要共享的 `causality.planServiceAccount`。独立的设备覆盖证明使用单独的可信凭据。
5. 按下文选择迁移所有者。确认控制服务、证书、探针白名单和存储输入就绪后启用 Operator。多个 Graph Worker 必须使用 Kubernetes Lease，单进程 LocalLease 不能协调多个副本。

## Job 授权

令 `ETRACE_CAUSALITY_TENANT` 与 Query、Collector 和 Worker 使用的租户一致，默认 `default`。Webhook 在工作负载命名空间生成 `etrace-token-<摘要>`，Secret 名见 `etrace.io/token-secret`。每个 Secret 包含 `tenant`、`job-id`、`read-only-token`、`read-write-token` 和 `scoped-tokens.yaml`。最后一个文件的顶层是 `scoped_tokens` 数组，每项包括 `token`、`tenant`、单元素 `jobs` 和布尔 `read_only`。

将审核过的 Secret 名列入 `query.scopedTokenSecrets`。Chart 只投影授权文件，Query 按 `scoped_token_files` 中的绝对路径读取。最多 128 个文件，每个文件最多 64 KiB。跨命名空间时，通过受控 Secret 分发流程将授权文件同步到 Query 所在命名空间。禁止自动信任工作负载提交的任意授权文件。原始 Secret 同时包含读写令牌，不能直接分发给只读用户。限制管理令牌和 Basic Auth 凭据的访问范围。

旧版 `authorized_jobs` 会触发拒绝。升级前备份旧策略，按新格式重新签发 Job Secret，并滚动更新全部 Query 副本。更新同名 Secret 后也需滚动重启。确认旧令牌已失效，再恢复准入。终态归档需要有效的本地 Job 写令牌和 Query 端对应策略。只在作业结束后 15 分钟内尝试归档，限制归档 ConfigMap 的读取权限。

## 目标进程和回收

- Pod 使用 `etrace.io/instrument` 指定 `nccl`、`cupti`、`otel` 或组合。注入容器将选中的库复制到独立卷。SDK 镜像需提供对应版本的文件。应用只读挂载 Job Socket 目录。
- 默认单绑定模式下，由可信的节点进程管理方在容器启动后填写 `etrace.io/target-pid`，值为宿主机 TGID。多容器 Pod 可用 `etrace.io/target-container` 选择容器，默认第一个。容器重启后更新 PID。同一个 Job 在一个节点只允许一个目标 Pod 和一个发送进程。多进程启动器要选择实际发布数据的进程。
- `CausalityPolicy.spec.allowedProbes` 只能使用 `agent.control.allowedProbes` 授权的探针。Agent 依赖宿主 PID 命名空间和可见的 cgroup v2 路径，核对 Pod UID、完整容器 ID、进程出生时间和 Socket 对端。查看 `status.bindingErrors`、`status.activeBindings` 和 Agent 的 `/api/v1/control/status` 确认结果。需要完整收流时，在业务采集开始前确认 Socket 与能力文件已经可读。
- 每 30 秒续约，Agent 对 90 秒未续约的 Fleet 会话执行回收。绑定变化时先按原绑定标识解绑。节点失联时检查本地 spool 积压和恢复情况。会话已释放并不能证明最后一批数据已被存储接受。

启用 Agent 控制面需要 gRPC 事实出口、经验证的 TLS、独立的控制和摄取凭据，以及绝对路径的 spool 目录。仅导出 OTLP 时将 `agent.control.enabled` 设为 `false`。控制面和静态会话共用 spool 下的 `cai-freeze.sentinel`。遇到链接、异常权限或无法检查文件时，先检查目录属主和文件类型，禁止靠强制解冻推进回滚。

动态会话异常或积压达到上限时就绪检查失败。会话变更期间或冻结状态不确定时，控制状态接口返回 503，Operator 应等待再次核对。spool 字节数包括待送达的计划回执。控制面审计记录操作和 HTTP 状态，节点、作业和来源标识使用 SHA-256 的前 16 个十六进制字符用于关联。短摘要不能作为授权依据。

### 同一作业的进程级多绑定

1. 先更新 CRD、Operator 及其 RBAC。只允许受信调度器或管理员写入 `CausalityPolicy`，限制策略命名空间内 `etrace-bind-*` ConfigMap 的读写和删除。旧控制器不理解多绑定，混合升级期间保持 `spec.bindingMode` 为空或 `single`。
2. 在控制命名空间创建受保护的 ConfigMap。键为 Kubernetes 节点名，值为该 Node 的 `metadata.uid`。节点更换后更新映射并重启对应 Agent。设置 `agent.control.multiBindings.enabled=true`、`nodeUIDConfigMap`、`clusterUID` 和 `tenant`，后面三个字段也在 `multiBindings` 下。租户须与 Operator 的 `ETRACE_CAUSALITY_TENANT` 一致。启用 gRPC 出口、双向 TLS 和独立的控制令牌，按节点资源核对 `maxSessions`、`sessionBudget` 和探针授权。
3. 对每个目标节点核查 `GET /api/v2/control/status`，确认 `binding_modes` 包含 `multi`、`supported_features` 包含 `binding_sets_v2`，节点 UID 和启动 ID 与集群一致。缺少兼容协议、节点身份不符或同一节点存在两个可用 Agent 时，控制器暂停新增绑定。
4. 在现有策略中设置 `spec.bindingMode: multi`、`clusterUid`、`attemptId`、正整数 `generation` 和完整的 `targets`。调度重试使用新的 `attemptId`。每个策略最多 256 个节点、2048 个进程，还受 Kubernetes 对象大小限制。按节点和作业拆分大策略，避免选择器交叉授权。

每个实际发送进程占用一行。调度器须独立确认选中 Pod 的完整进程清单。Pod 注解、SDK 声明和 Rank 不能授权绑定。

| `targets[]` 字段 | 可信来源与用途 |
|---|---|
| `jobId`、`nodeName`、`nodeUid`、`bootId` | 作业授权、Node 名称、UID 和 `status.nodeInfo.bootID` |
| `podName`、`podUid`、`containerId` | 同命名空间 Pod 与当前运行容器，保留运行时前缀和完整的 64 位十六进制 ID |
| `targetPid`、`processBirth`、`pidNamespace` | 宿主机 TGID、`/proc/<TGID>/stat` 第 22 字段按 `CLK_TCK` 换算的启动后纳秒数（向下取整）、`/proc/<TGID>/ns/pid` 指向的命名空间 inode |
| `members[]` | 每个进程最多 64 项，含 `groupUuid`、`membershipEpoch`、`rank`、`localRank`。可补充 `deviceUuid`、`partition`、`contextGeneration`。成员关系变动会更新对应绑定的代际 |
| `sdkSocket` | 启用时，由可信启动器在每个进程启动 SDK 前覆盖 Webhook 注入的 `ETRACE_FACT_SOCKET`，默认路径为 `/var/run/etrace/jobs/<jobId>/events.<宿主机 TGID>.sock`。完整路径须短于 108 字节，挂载目录与作业一致 |

控制器按节点分批调用 `bind`、`renew`、`unbind`，每批最多 64 条、256 KiB，服从 Agent 宣告的更低上限。每轮最多并行访问 8 个节点。正常续约按策略错峰，间隔不超过 30 秒，租约期为 90 秒。每条回执核对绑定 ID、代际和请求 ID。新增绑定前先持久化 `PREPARE` 意图。收到部分回执时撤销本轮新绑定，保留已验证的其他进程并重试未确认的撤销。

只有 `status.observedGeneration` 等于策略的 `metadata.generation`，且 `bindingPhase=ACTIVE`、`activeCount=targetCount`、`bindingErrors` 为空时，才将本轮列出的进程视为全部就绪。仍需独立核对作业清单和实际收流。状态中的 `bindingPages` 指向带有摘要与策略所有权校验的 ConfigMap，每页最多 64 条，交替写入两个槽位。读取 `bindings.json` 时保留 64 位整数精度。`spec.generation` 是新绑定代际的下限，撤销时读取原记录的 `generation`，保留原身份字段并设置对应的 `revokeGeneration`。单纯漏列进程会停止续约并报错。容器退出或被替换后，控制器从 API 服务器复核原身份再回收。

回滚时先将目标缩至单绑定模式支持的范围，再切换到 `single` 或删除策略。等待 `DRAINING` 完成、分页引用清空并释放 `fleet.etrace.io/revoke-bindings` 终结器后再降级 Agent 和 Operator。原节点失联或分页损坏会阻塞回收。先恢复连接或可信备份并核对 Agent 会话。租约超时不能证明解绑已确认或数据已入库。

## ClickHouse 迁移

`clickhouse.migrationJob.managedByOperator=true` 时，Chart 生成 `etrace-migrate` ConfigMap，Collector 关闭自动迁移。配置示例如下。替换镜像、地址和预创建的 Secret 名。

```yaml
clickhouse:
  addresses: ["clickhouse.etrace.svc.cluster.local:9440"]
  existingSecret: etrace-clickhouse
  tlsCASecret: etrace-clickhouse-ca
  migrationJob:
    managedByOperator: true
```

```yaml
apiVersion: fleet.etrace.io/v1alpha1
kind: ETraceCluster
metadata:
  name: etrace
  namespace: etrace
spec:
  imageRepository: registry.example.org/etrace
  version: "release-1"
  migration:
    configMap: etrace-migrate
    credentialsSecret: etrace-clickhouse
    caSecret: etrace-clickhouse-ca
    timeoutSeconds: 600
    attempt: 0
```

- 凭据键为 `clickhouse-user` 与 `clickhouse-password`，CA 键为 `ca.crt`。ConfigMap 中的 `migrate.yaml` 通过 `${CLICKHOUSE_USER}` 和 `${CLICKHOUSE_PASSWORD}` 引用凭据。使用与证书 SAN 匹配的原生 TLS 地址。未设置 CA Secret 时仍使用原生明文协议。对外部数据库应显式开启 TLS。
- 如选择 Helm 执行迁移，单独启用 `clickhouse.migrationJob.enabled`，预先准备 `clickhouse.existingSecret` 和所需 CA。不要再为同一发行实例启用 Operator 升级。两者均禁用时沿用 Collector 的自动迁移行为。
- `etrace migrate -config /etc/etrace/migrate.yaml` 执行后退出。Operator 还会传递配置文件摘要。查看 Job 日志里的用户、数据库、版本、语句数、DDL 摘要与结果。摘要标识计划中的语句，不代表对线上表结构做过完整比对。DDL 可部分成功。启用 `update_causal_ttl` 时还需要顶层 `backup_ref`，程序只检查引用非空，发布方需验证备份可恢复。
- 超时、失败、输入漂移或 Job 消失时，检查状态、数据库 DDL 日志及迁移进度。等待旧 Job 终止，确认可安全重入后再增加 `spec.migration.attempt`。镜像回滚设置 `spec.rollback.targetVersion`。先冻结追采，等待 Agent 排空，再缩容并恢复工作负载。排空超时会阻止继续回滚。回滚后核对副本数、Lease 和冻结状态。镜像回滚不会撤销 DDL，需事先确认旧版兼容性。

## 上线检查

升级前先核对控制面出口和凭据，重建未启用 ClickHouse OpenSSL 的旧构建镜像。先在一个节点验证绑定、冻结、排空、解冻和心跳，再扩大范围。若就绪探针持续失败，暂停发布，保留 spool 与 Worker Lease，恢复上一版镜像及对应配置。此次健康度和控制逻辑变更无需变更表结构。

`make check-capabilities` 校验文档和代码引用。`make test-fleet` 编译、静态检查并运行控制器和 Chart 测试。`make test-fleet-query` 使用 Docker 内的真实 Query 和 ClickHouse TLS，Kubernetes 对象由测试客户端承载。

目标集群还需实际验证注入和目标进程绑定、进程重启和节点替换、旧绑定回收、Operator 主从切换、Worker 租约丢失、存储副本与 Keeper 故障、证书轮转和恢复。记录队列、丢失范围、Agent CPU/RSS、磁盘写入、业务 p99 和最终 revision 可见延迟。多 GPU、MIG、NCCL 与双端 RDMA 应分别保留真实工作负载和负向证据。
