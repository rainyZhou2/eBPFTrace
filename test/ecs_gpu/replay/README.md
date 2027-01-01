# GPU 归档的离线回放

在仓库根目录执行。输入目录应包含已校验摘要的 `trace16-0.tgz`、`trace16-1.tgz`，归档内事件路径为 `trace16/<rank>/events.jsonl`。查询会保留原始事件标识和时间戳。不要将包含真实标识的归档或结果提交到 Git。

```sh
PYTHONPATH=sdk/framework:test/ecs_gpu python3 -B -m unittest discover -s test/ecs_gpu/replay -v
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

训练报告另需同目录中 `training` 和 `trainproof` 两批的原始归档、逐文件 SHA-256 清单、启动器状态码以及两台主机的 `inventory*.log`。输出目录需已存在且无同名文件。

```sh
python3 -B test/ecs_gpu/training_report.py --root "$data" --output "$out"
```
