# GPU 归档的离线回放

在仓库根目录执行。输入目录应包含已校验摘要的 `trace16-0.tgz`、`trace16-1.tgz`，归档内事件路径为 `trace16/<rank>/events.jsonl`。查询会保留原始事件标识和时间戳。不要将包含真实标识的归档或结果提交到 Git。

```sh
PYTHONPATH=sdk/framework:test/ecs_gpu:test/ecs_gpu/inference python3 -B -m unittest discover -s test/ecs_gpu/replay -v
PYTHONPATH=test/ecs_gpu python3 -B -m unittest discover -s test/ecs_gpu -p test_attribution.py -v

data=/path/to/verified/archives
out=$(mktemp -d)
test/ecs_gpu/replay/run.sh "$data" trace16 "$out/default"
REPLAY_MODE=query REPLAY_BEFORE_MS=300 REPLAY_AFTER_MS=300 \
  test/ecs_gpu/replay/run.sh "$data" trace16 "$out/wide"
REPLAY_MODE=fields test/ecs_gpu/replay/run.sh "$data" trace16 "$out/fields"
REPLAY_MODE=scale REPLAY_TRIALS=3 test/ecs_gpu/replay/run.sh "$data" trace16 "$out/scale"
```

本地需要 Docker、Git、OpenSSL、Python 3.9+ 和已准备好的镜像 `etrace-cpp-builder`、`clickhouse/clickhouse-server:24.8`。每次运行指定一个不存在的输出目录。默认新建临时构建卷，退出时移除。若通过 `REPLAY_PRIVATE_BUILD` 指定已有的独占 `etrace-l20-query-*` 构建卷，调用者负责删除。ClickHouse 与调用端共享隔离网络命名空间，服务只通过回环访问。临时凭据由脚本生成，证书和服务配置仅写入临时内存文件系统。

- `all` 是默认模式，执行 `scale` 和 `query`。构建使用当前工作树，输出中的 `revision` 只记录基础提交。比较前后版本时，需分别准备对应工作树，核对 `build.log` 中二进制 SHA-256、镜像 ID 和输入摘要。
- `query` 经 TLS Collector、ClickHouse、Worker 和 HTTPS Query 重放原事件。默认取 rank 2 的每个非预热 DEVICE_COMPLETE，窗口从标记前 210 ms 到标记后 100 ms，可用 `REPLAY_RANK`、`REPLAY_BEFORE_MS` 和 `REPLAY_AFTER_MS` 调整。第二次提交时暂停 Worker，确认请求进入队列后替换进程，验证恢复。此项只覆盖本地队列恢复。导出的 `PARTIAL` 状态和不确定原因应原样保留。
- `fields` 要求采集包含 CUDA 错误、复制种类及字节数。核验数据库中的事件标识与字段编码，再按错误类别和复制方向分别检查图节点。
- `scale` 使用两机 16 卡的同一组就绪和完成事件重建虚拟身份与成员关系。命令逐次启动 Linux CLI，结果只反映单机处理给定输入和求解一个目标的开销。每档默认三次，可指定 1 至 10 次。报告包括故障输入、预算限制和分片一致性校验。

## 完整 CUPTI

归档名与原始事件的作业 ID 分开。输入为同一台机器的 `trials-0.tgz` 和 `trials-0.sha256`。先核对完整的 18 个采集窗口，再从第一个配对选取采集臂，原样推送整个窗口。首个正式计时步的内核与事件门控各导出一次。每份导出都要覆盖该窗口全部事件，若诊断为 PARTIAL 则另行查看原因。不要合并来源 ID 可重复的独立试验。

```sh
REPLAY_MODE=cupti REPLAY_ARCHIVE=trials-0 \
  test/ecs_gpu/replay/run.sh "$data" gpuab "$out/cupti-0"
```

## 双机 RDMA

用 [RC SEND 采集器](../fabric/run_send.py) 取回同一作业的 `<job>-0.tgz`、`<job>-1.tgz` 和对应的两份
`.sha256` 文件后，在 Query 允许的 24 小时时间窗内执行。保留原始时间戳和事件 ID。

```sh
REPLAY_MODE=rdma test/ecs_gpu/replay/run.sh "$data" "$job" "$out/rdma-$job"
```

回放核对归档摘要、两端的 4096 字节载荷及九条事件在 ClickHouse 的身份。
接收端由传输阶段确定，支持反向发送。查询窗口覆盖两端所有事件及其时钟不确定度，再应用前后余量。
`query/REMOTE_VISIBLE-1` 和 `query/REMOTE_CONSUME-2` 保留原始 Query 导出。
仅当接收端消费报告为 COMPLETE、无拒绝事件且两条 SEMANTIC 传输边与两端工作请求一致时，
才写入 `query/rdma.json`。独立硬件验收仍需核查原始采集环境，离线结果不证明 NCCL 使用 RDMA 或 GPU 被阻塞。

## 单机推理

`inference` 只读取一次带 eTrace 回执的 vLLM 调度器运行。假设 `lab.py` 已取回
`infer-1.tgz` 和 `infer-1.sha256`，且归档中包含 `infer/tp2/{events.jsonl,receipts.jsonl,result.json}`。
运行目录末级名称必须与事件 `job_id` 一致，同一归档中的该名称须唯一。用生成权重完成的旧运行与
完整检查点运行分别导出，不能合并计数。Query 只接受最近 24 小时内已结束的窗口，请及时导出，不要修改事件时间戳。

```sh
REPLAY_MODE=inference REPLAY_ARCHIVE=infer-1 \
  bash test/ecs_gpu/replay/run.sh "$data" tp2 "$out/tp2"
```

先核对归档内每份文件的 SHA-256、来源与终止回执、逐请求输出序号和时间戳。入库后独立检查
ClickHouse 中每个事件 ID，在 `query/storage.jsonl` 保存序列化载荷的摘要。对每个请求的首个和最后一个
输出各提交一次诊断，并在同一图版本中核对目标事件身份和 `OUTPUT` 阶段。具体窗口默认同 `query`。
`query/index.json` 记录请求标识、原始目标、模型版本（如有）和诊断地址，`query.csv` 仅列汇总。
推理调度器没有设备 Rank，CSV 中该列留空。单个窗口可能只包含请求的一部分，不能从窗口直接推算整次推理收益。

## 服务端调度与网关对账

`REPLAY_MODE=serving` 回放**一个副本、一个调度器进程、一次连续运行**的闭合样本。先在已授权的独占副本采集，再在本地回放。只接收 [SDK 已适配的调度器版本](../../../sdk/framework/inference/_scheduler.py)，目前为 vLLM V1 0.11.0 和 SGLang 0.5.6。[独立模型部署入口](../inference/README.md) 使用其他版本，其启动探针、P/D 记录和离线 `inference` 归档均不能直接替代这组输入。

### 采集

在 Linux 调度器进程启动前，将仓库下的 `sdk/framework`、`test/ecs_gpu/inference` 和 `test/ecs_gpu/replay` 加入 Python 导入路径。由副本集成方在调度器所属线程调用 [`observe_replica`](serving_capture.py)，接流前挂接，停止接流并排空已接收请求后退出。以下参数由已有服务传入，`run_window_and_drain` 执行原调度循环并完成排空。

```python
from serving_capture import observe_replica

with observe_replica(
    scheduler, private_root / "serving" / "trial1",
    engine=engine, model=model, revision=revision, epoch=engine_epoch,
    clock_error_ns=clock_error_ns, request_identity=lookup_gateway_attempt,
):
    run_window_and_drain()
```

- `private_root` 为私有目录的 `Path`，预先创建 `serving/`，保持 `trial1/` 不存在。末级目录名用作 job，长度 1 至 64，首位字母或数字，其余可含下划线和连字符。
- `engine` 为 `vllm` 或 `sglang`，`model` 传公开模型标识，`revision` 为固定版本的 40 位小写十六进制提交 ID。引擎重启后更新正整数 `engine_epoch`，另起目录。两侧分别提供实测时钟误差上界，单位为纳秒，范围 1 至 1,000,000,000。
- `lookup_gateway_attempt(native_id)` 必须从可信映射返回 `(unit_key, attempt)`。使用网关分配的 32 位小写十六进制不透明标识，重试保留该标识并递增正整数尝试号。采集器固定使用 `main` 分支。禁止记录原生请求 ID、提示词、输出正文或凭据。
- [本机接收器](../inference/facts.py) 用 Linux 数据报凭据校验发送进程。窗口应短于 240 秒，单次接收等待上限 90 秒，含事件、回执和结束标记合计最多 20,000 个数据报。任一投递、回执或挂钩错误都使本次样本不合格。保留失败目录用于排查。

### 独立网关记录与归档

网关独立导出本窗口全部已送至该调度器的请求尝试，按原始字节保存为同目录的 `gateway.jsonl`。从网关可信渠道另取该文件的 SHA-256，留存来源与授权记录。禁止从调度事件反推网关记录，或用待验归档现算的摘要充当外部凭据。

| 行 | 必需字段与约束 |
|---|---|
| 第一行 | `schema` 为 `gateway-v1`，`job`、`engine`、`model`、`revision` 与采集一致，`origin` 为 `synthetic` 或 `production` |
| 后续每行 | `unit_key`、`branch`、`attempt` 标识一次尝试。另含 `accepted_ns`、`finished_ns` 两个 Unix 纳秒时间戳、`clock_error_ns`、最终 `output_tokens` 总数和 `result` |

共 1 至 48 次尝试，文件不超过 128 KiB，不得附加其他字段。`result` 允许 `SATISFIED`、`CANCELLED`、`ERROR`、`TIMED_OUT`，须与调度器终态一致。保留重试、取消和错误尝试。生成两个归档文件时保持相对路径一致。下例在 Linux 上打包，将 `serving-0.tgz` 与 `serving-0.sha256` 一同回传至本地私有目录 `$data`。

```bash
set -euo pipefail
umask 077
cd "${PRIVATE_ROOT:?}"
archive=$(mktemp -d)
files=(serving/trial1/{events.jsonl,receipts.jsonl,result.json,gateway.jsonl})
sha256sum "${files[@]}" > "$archive/serving-0.sha256"
tar -czf "$archive/serving-0.tgz" "${files[@]}"
```

在仓库根目录按原始时间戳回放，仍受最近 24 小时及窗口必须已结束的限制。

```bash
REPLAY_MODE=serving REPLAY_ARCHIVE=serving-0 \
  REPLAY_GATEWAY_SHA256="${GATEWAY_SHA256:?}" \
  bash test/ecs_gpu/replay/run.sh "$data" trial1 "$out/trial1"
```

### 结果解释

回放核对归档摘要、事件序号、终止回执、请求集合、批次成员和代次、输出偏移与 token 数，并按两端时钟误差核对网关窗口。每个成功尝试取首尾输出包，单包只取一次。一次输出包可能包含多个 token。至少要有两个不同的成功输出事件，才能执行第二次诊断的 Worker 恢复检查。

`query/index.json` 中 `source.requests` 按尝试计数，`source.outcomes` 保留全部终态。仅成功尝试计入 `source.server_ttft_ns`，从调度器接收请求到首个输出包，未包含此前的网关排队及网络耗时。保留原始 JSONL、摘要、`query/storage.jsonl`、各诊断导出和 `QUERY.md`，不要提交论文数据。回放通过表示这些记录在检查范围内一致。`declared_origin` 来自网关声明，外部摘要只能固定文件内容。真实生产流量、实际加载的模型权重、设备阻塞及跨故障域恢复均需独立证据。

## 训练报告

训练报告另需同目录中 `training` 和 `trainproof` 两批的原始归档、逐文件 SHA-256 清单、启动器状态码以及两台主机的 `inventory*.log`。输出目录需已存在且无同名文件。

```sh
python3 -B test/ecs_gpu/training_report.py --root "$data" --output "$out"
```
