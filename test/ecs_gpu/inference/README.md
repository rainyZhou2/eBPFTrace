# 固定权重的本地服务与双机传输检查

下面命令从包含 `inference/` 的工作目录执行。使用已有的隔离 Python 环境及本地权重。脚本不下载文件、不分配云资源、不更改防火墙。离线调度测试仍由 [run.sh](run.sh) 调用 vLLM 0.10.1。服务入口需要下列独立环境，启动前用 `--check-runtime` 核对，不要覆盖原环境。

| `--profile` | 每机完整快照的仓库名 | 分片字节数 | 服务配置 |
|---|---|---:|---|
| `r1-70b` | [deepseek-ai/DeepSeek-R1-Distill-Llama-70B](https://huggingface.co/deepseek-ai/DeepSeek-R1-Distill-Llama-70B/tree/b1c0b44b4369b597ad119a196caf79a9c40e141e) | 141107497606 | vLLM 0.18.1 单机 TP8 |
| `r1-70b-pd` | 同一 70B 快照，每机各一份 | 141107497606 | vLLM 0.18.1、NIXL 0.9.0 和 UCX，双机各 TP8 |
| `v4-flash-fp8` | [sgl-project/DeepSeek-V4-Flash-FP8](https://huggingface.co/sgl-project/DeepSeek-V4-Flash-FP8/tree/ae01d80c06cdfe30581edfd0e1c5449dc7ed7f17) | 294038841472 | SGLang 0.5.22 单机 TP8，限 H100/H200 |
| `r1-0528-int4` | [RedHatAI/DeepSeek-R1-0528-quantized.w4a16](https://huggingface.co/RedHatAI/DeepSeek-R1-0528-quantized.w4a16/tree/4d73302e8554399f73a4bc2d020e30e1365bb944) | 386848810320 | vLLM 0.18.1 双机 TP8 × PP2，使用内置 DeepSeek V3 和 compressed-tensors |

每机另留空间给分词器、引擎缓存和日志。双机使用相同的绝对模型路径、版本、驱动环境和测试 ID。V4 使用 SGLang 团队转换的 FP8 权重，按[官方 Hopper 配置](https://docs.sglang.io/cookbook/autoregressive/DeepSeek/DeepSeek-V4)限制。L20 预检会拒绝该配置。支持列表只定义脚本允许尝试的组合，内核、可用显存和运行结果仍需现场验证。

## 快照与环境预检

准备已完成的只读目录，只含 [snapshots.json](snapshots.json) 中对应版本的五个 JSON 文件和 [shards.json](shards.json) 中全部分片。不得有符号链接、第三方代码、缓存目录或额外文件。测试账号应独占节点并禁止其他进程改写快照。清单使用固定版本的配置、索引、分词器和生成配置 SHA-256，以及 Git LFS 分片 OID 和字节总数。V4 和 W4A16 的索引记录了与成品不符的 `metadata.total_size`，服务入口额外保留其值，并核对 LFS 总字节数、所有文件名、头部长度和逐文件摘要。W4A16 的 64 个分片含索引指定的 `model_mtp.safetensors`。

```bash
set -euo pipefail
umask 077
export CUDA_VISIBLE_DEVICES=0,1,2,3,4,5,6,7
PROFILE=r1-70b
python3 -B inference/serve.py --profile "$PROFILE" --check-runtime
python3 -B inference/serve.py --profile "$PROFILE" --verify-only --model "${SNAPSHOT:?}"
python3 -B inference/serve.py --profile "$PROFILE" --run-id "${RUN_ID:?}" \
  --model "$SNAPSHOT" --out "${EVIDENCE:?}/$RUN_ID" --duration-seconds 300
```

`RUN_ID` 用 1 至 48 位小写字母、数字及连字符，首位为字母或数字，每次更换。运行前确保 Linux 主机有八张同型号空闲卡，每卡至少 44000 MiB，空闲比例至少 95%。启动器独立检查显卡清单、计算进程、引擎版本、PyTorch 的 CUDA 和 NCCL 能力，随后完整重验权重。单次验证须读完全部分片，外层作业时限应计入读盘时间。没有权重时可单独执行环境预检。首次试运行先用独占测试节点和短窗口。

## 双机运行

使用两个已授权的私网地址，专用网络策略只允许两台测试机互访。引擎内部连接、NIXL 及动态端口依赖可信隔离网络，不能暴露到公网或不受信任租户。脚本检查对端路由、源地址及网卡，无法验证安全组。API 只监听各机 `127.0.0.1:8000`。在两台机器各运行一次，`RANK` 对应 `HEAD_IP` 为 0，`WORKER_IP` 为 1。两端均为前台进程，任一端失败应终止另一端并保存失败日志。

```bash
PROFILE=r1-70b-pd
network=(--nodes "${HEAD_IP:?}" "${WORKER_IP:?}" --node-rank "${RANK:?}" --nic "${NIC:?}")
python3 -B inference/serve.py --profile "$PROFILE" "${network[@]}" --check-runtime
python3 -B inference/serve.py --profile "$PROFILE" "${network[@]}" --run-id "${RUN_ID:?}" \
  --model "${SNAPSHOT:?}" --out "${EVIDENCE:?}/$RUN_ID-$RANK" --duration-seconds 600
```

改用 `PROFILE=r1-0528-int4` 可启动 [vLLM 多机多进程模式](https://docs.vllm.ai/en/v0.18.1/serving/parallelism_scaling/)。默认主端口 29500，rank 1 使用 `--headless`，只在 rank 0 发启动探针。工作进程退出码无法单独证明模型已就绪。

### 70B 预填充和解码分离

rank 0 预填充，rank 1 解码。两个 API 分别完成一条合成探针后，在独立控制机上将两条经过指纹验证的 SSH 连接分别做回环转发，8100 指向 rank 0 的 `127.0.0.1:8000`，8200 指向 rank 1 的 `127.0.0.1:8000`。仅允许本次专用检查流量。KV 通过 [NixlConnector](https://docs.vllm.ai/en/v0.18.1/features/nixl_connector_usage/) 在两机间传输，握手默认端口 5600。使用 CPU 暂存和 UCX TCP，每卡 KV 上限 2 GiB。握手主机和网卡均由指定内网决定。此路径不提供 RDMA 证据。

```bash
python3 -B inference/pd_transfer.py --run-id "${RUN_ID:?}" --prefill-host "${HEAD_IP:?}" \
  --out "${EVIDENCE:?}/$RUN_ID-transfer"
```

检查使用同一请求 ID 和 128 个合成输入 token，预填充端生成一个 token，校验引擎、请求、TP、远端地址、端口及完整块集合后才转交解码端生成八个 token。重算回退关闭，失败请求不重试。两端成功计数须各增加一次，解码端还须同时观测到外部 KV token、传输数与传输字节增量。任一端计数回退、过期、通知或传输失败均中止。证据保存在 `pd.jsonl`。独占窗口的聚合指标不能证明各个物理通道的阻塞时长。

## 停止、取证和回滚

进程组收到启动超时、结束窗口或中断后退出，停止宽限 15 秒后强制回收。默认启动预算 1800 秒，从启动引擎开始计时。保留私有目录中的 `settings.json`、`lifecycle.jsonl`、`engine.log`、`nccl-*.log` 和 P/D 结果。服务探针只验证合成请求能得到完整响应。线上流量、调度链、设备因果归因及优化收益另行验收。将记录与独立 Query 导出留在本地忽略目录，核对后关闭两端和 SSH 转发，确认 GPU 进程释放，仅清理本次创建的临时工作目录。原离线工具链可独立继续使用。
