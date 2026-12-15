# Query 诊断界面与运行监控

## 使用诊断界面

在 Query 的 HTTPS 入口打开 `/#tab=causality`。输入作业尝试 ID，可选填 32 位小写十六进制 Trace ID，点击 **Find recent events** 查找最近一分钟的目标。选定事件后点击 **Diagnose**。创建操作使用服务端返回的时间窗口和事件标识，重试同一选择会复用幂等键。点击 **Recent diagnoses** 可以找到该作业最近的自动或手动诊断。也可输入已有诊断 ID，按需指定版本并点击 **Load**。未指定版本时读取最新结果。等待中的任务每秒更新一次，最多自动重查 20 次，之后可手动刷新。

同一份诊断的图、矩阵和模拟请求绑定已加载的版本。切换 ID、版本或主标签时，页面会停止旧请求和轮询。**Cancel diagnosis** 会向服务端取消整个诊断。关闭页面或停止浏览器请求不会取消服务端任务。

| 视图 | 排查方法 |
| --- | --- |
| Evidence | 先看状态、时钟质量和截断标志，再核对候选根因、路径、边界、来源缺口和影响。线程阻塞、关键路径延迟、对端 GPU 影响的计量范围不同，不能直接相加。未知值保留为 Unknown。 |
| Timeline | 按主机、CPU、资源或 Rank 分组，平移、缩放或恢复当前页。横轴使用归一化纳秒相对页起点的差值。事件宽度有最小点击范围，精确时间以详情为准。缺归一化时间、跨时钟域或跨校准代际的区间单独列出。时钟不确定度不足时不能从重叠图推断先后。 |
| Causal graph | 点击分支事件或边端点检查证据。点击关系名称查看规则、原因、证据引用和时间界。**Trace links** 仅展示当前页与选中事件相关的依赖。只有 SEMANTIC 作为已证依赖展示，OBSERVED 和 INFERRED 保持候选状态。等待环与执行路径分别列出。 |
| Rank matrix | 按组、序列命名空间、成员代际与序号选择一次通信。点击阶段中的事件 ID 查看详情。缺失成员、阶段缺失、描述冲突和传播证据分开展示。 |
| What-if | 在当前图页选择事件，或在事件详情点击 **Model change**。逐项添加纳秒缩减量、可选敏感性上下界，或独立指定重放池容量。最多 128 项，每个事件仅一项。点击 **Run simulation** 查看校准范围、假设、基线、收益区间、单项与边际影响。未校准、依赖不全和资源模型不支持的情形以服务端状态为准。 |
| Compare | 基准 ID 留空表示同一诊断。可填基准版本或另一诊断的 ID。差值按当前值减基准值计算，任一值缺失时保留 Unknown。作业或目标变化会提示。 |
| Collection | 查看建议的来源、覆盖缺口、预算、TTL 和后续诊断。输入节点名，点击 **Check node** 读取该作业的采集状态、来源可用性、开销与时钟。最新观测可能晚于诊断窗口。此处不会切换探针。 |

图节点与边各自按服务端游标分页，每类每页最多 200 项。图外的证据引用仅在事件身份可核对时读取详情。分支和证据链显示前 64 项，矩阵每页 100 个 Rank。**Export JSON** 和 **Export HTML** 默认携带当前图页、诊断摘要、跨 Rank 证据及已有的模拟和对比结果。选择 **All graph pages** 时每类最多读取 20 页，每页最多 500 项，超过限制、30 秒超时或版本不一致均停止导出。全页导出仍受服务端截断标志约束。HTML 是无脚本的离线报告。文件包含作业、资源、事件及主机标识，应按诊断数据的访问范围管理。

## 作业级授权

在 Query 的 `auth` 中配置独立的 Bearer 令牌。使用受控的 Secret 注入，避免将凭证放进 URL、浏览器存储或仓库。

```yaml
auth:
  scoped_tokens:
    - token: "${ETRACE_READ_JOB_TOKEN:?}"
      jobs: ["train-2026-12-15.1"]
    - token: "${ETRACE_WRITE_JOB_TOKEN:?}"
      jobs: ["train-2026-12-15.1"]
      read_only: false
```

作业 ID 精确匹配，区分大小写，不接受通配符。省略 `read_only` 时只允许读取。只读令牌不能创建、取消或 POST 模拟。限定作业的凭证不开放全租户 Off-CPU 和 Trace API。通过受信的反向代理注入单个 Authorization 请求头后，建议直接访问 Causality 链接。静态资源公开，数据 API 独立鉴权。

原有 `tokens` 和 Basic 账号具有全租户权限。禁止令牌重复、空作业列表、空凭证和匿名访问与作用域令牌共用。客户端证书单独授予全租户访问时，不能同时配置作业令牌。先在测试租户用两组凭证核对同作业、跨作业、读与写的权限，再切换入口。回滚到不支持 `scoped_tokens` 的版本时先停止限定作业的流量，撤除专用令牌配置，再回退 Query。切勿将这些凭证移入全租户令牌列表。

## 告警与仪表盘

将 [告警规则](../deploy/observability/alerts.yml) 加入已有 Prometheus 的 `rule_files`。将 [仪表盘 JSON](../deploy/observability/etrace.json) 放入已有 Grafana 文件供应目录，或导入后选择 Prometheus 数据源。两个文件均不部署新服务。

- 内网按实例抓取 `/metrics`。默认端口分别为 Agent 9431、Collector 9432、Query 9433、Graph Worker 9434。对应抓取作业名为 `etrace-agent`、`etrace-collector`、`etrace-query`、`etrace-graph-worker`。建议抓取间隔不超过 30 秒。调整作业名或命名空间时同步更新筛选器。
- `up` 显示抓取结果。Kubernetes 就绪规则要求已有 kube-state-metrics 提供 `kube_pod_status_ready`，默认匹配 `etrace` 命名空间。缺少这一来源时直接检查各实例的 `/readyz`。无采集数据时图表留空。服务发现中彻底消失的目标需另设期望副本或缺失目标检查。
- 持续丢失先检查采集预算、队列淘汰和磁盘。单次损坏即需排查。时钟长期未同步时暂停跨机时序判断。持续重试时联查 Collector 限流、写入错误和存储延迟。
- Worker 运行耗时的五分钟 p95 连续五分钟高于 5 秒触发警告。该指标只计单次执行。最近轮询的任务数可能被不同副本重复观察。检查写入、租约与失败原因后再调整并发。Collector 批次写入 p95 告警初值为 1 秒，应按部署基线调整。
- 发布前在小范围验证采集、路由、恢复通知和仪表盘。回滚时撤回对应规则或还原前一版仪表盘，不需要改动存储。

## 离线验证

已安装 Node.js、Playwright 和 Chromium 时，执行以下命令。若浏览器位于自定义路径，设置 `ETRACE_CHROMIUM`。浏览器测试直接读取 Query 静态文件，按生产 CSP 加载页面，并在浏览器边界拦截请求使用本地数据。测试不接触 GPU、生产凭证或外部 API。设置 `ETRACE_UI_CAPTURE` 为本地目录可以保存各视图截图。

```sh
node --test test/ui/causality.test.cjs
promtool check rules deploy/observability/alerts.yml
(cd test/ui && promtool test rules alerts.test.yml)
```

浏览器测试覆盖展示与请求契约。线上仍需核实部署的代理鉴权、Query 与 Worker 版本兼容、监控抓取和现场校准。
