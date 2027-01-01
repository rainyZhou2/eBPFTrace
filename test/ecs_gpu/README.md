# 双机 L20 采集与诊断验收

仅在两台获准的空闲测试主机上运行。原始数据含主机标识、设备 UUID、进程、网络端点和时间戳，放在权限 0700 的独立目录。上线前先用独立临时文件和作业复验。所有对照使用同一驱动、应用、参数和输入。切换版本时重建输出目录，禁止覆盖失败样本。

## 准备

控制机需要 Python 3.10+、OpenSSH、已校验主机指纹的复用连接，另备 Docker Linux 构建环境用于离线 Query。不要把口令和私钥放进测试目录。两个 SSH 控制套接字命名为 `s0`、`s1`，对应已验证的主机，指纹文件为 `known`。使用独立于大文件回传的控制连接，启动窗口内不要并发传输。变量按实际环境赋值。

```bash
set -eu
umask 077
export LAB_SRC="$PWD/test/ecs_gpu"
export LAB_REMOTE="/var/tmp/etrace-$(openssl rand -hex 8)"
export LAB_CTRL="${PRIVATE_CONTROL_DIRECTORY:?}"
export LAB_HOSTS="${SSH_HOST_0:?},${SSH_HOST_1:?}"
export LAB_NET="${PRIVATE_IP_0:?},${PRIVATE_IP_1:?}"
export EVIDENCE="$(mktemp -d "$PWD/bin/ecs-l20-XXXXXXXX")"
export PYTHONDONTWRITEBYTECODE=1
```

两台主机分别创建同名私有工作目录。将 sdk/framework、sdk/cupti、sdk/nccl、sdk/rdma、test/sdk 中本次构建需要的源码按原目录结构放入，排除生成物、凭据和缓存。将本目录根层脚本、kernel.cu、toolchain.lock 和 inference 子目录放到工作目录根层。SDK 依赖原有 C++20 及 CUDA 工具链。脚本采用 Ubuntu 22.04 x86_64、CUDA 12.8/13.0、NCCL 2.29.3、Open MPI 4.1 和系统 nccl-tests 的路径。准备前检查版本、BTF、磁盘、GPU 空闲、内网时钟、接口名和 verbs 设备。eth0 必须是已授权的测试内网。

```bash
cd "$LAB_REMOTE"
umask 077
export HOME="$PWD" TMPDIR="$PWD" PYTHONDONTWRITEBYTECODE=1
export PATH=/usr/local/cuda-12.8/bin:/usr/local/openmpi/bin:$PATH
export LD_LIBRARY_PATH=/usr/local/cuda-12.8/lib64:/usr/local/nccl_cuda_12.8/lib:/usr/local/cuda-12.8/extras/CUPTI/lib64:/usr/local/openmpi/lib
uname -a
test -s /sys/kernel/btf/vmlinux
nvidia-smi topo -m
nvidia-smi -q -d PCI
chronyc tracking
ip -br link
ibv_devinfo -l
rdma link show
chmod 700 cxx wrap
bash prepare.sh
bash build.sh 12.8 --gpu
bash build.sh 13.0 --gpu
bash gpu.sh
```

按需用基线源码在另一私有构建目录生成 `old/libetrace-cupti.so` 和 `old/libnccl-profiler-etrace.so`。基线与当前版本的构建参数必须一致。控制机从数据目录启动下列程序。每次先确认上一任务已释放 GPU。retry16 只结束测试组内最后一个 Rank，必须确认授权并保留两台主机的非零退出状态和退出标记。restart16 是人工创建新通信组的恢复试验。nccl-tests 的跨机 daemon 仅通过两条已固定的 SSH 会话启动。

```bash
cd "$EVIDENCE"
python3 "$LAB_SRC/nccl_bench.py"
python3 "$LAB_SRC/lab.py" device
for run in old16 trace16 retry16 restart16; do
  python3 "$LAB_SRC/run.py" "$run"
done
python3 "$LAB_SRC/verify.py" old16 trace16 restart16
```

## 负载和回传

在两台主机的私有目录安装匹配的 PyTorch 2.7.1 Linux CPython 3.10 wheel。torch_stage.py 支持从另一台已核验的主机在内网传送该公开 wheel。只传递固定大小和哈希的公开文件。也可独立下载并按下列命令核验。严禁使用系统级 pip 安装。

```bash
python3 -m pip download --no-deps --only-binary=:all: torch==2.7.1
wheel=torch-2.7.1-cp310-cp310-manylinux_2_28_x86_64.whl
echo "fe955951bdf32d182ee8ead6c3186ad54781492bf03d547d31771a01b3d6fb7d  $wheel" | sha256sum -c -
python3 -m pip install --no-compile --no-deps --target tensor "$wheel"
python3 -m pip install --only-binary=:all: --no-deps --target deps filelock==3.18.0 fsspec==2025.5.1 jinja2==3.1.6 markupsafe==3.0.2 mpmath==1.3.0 networkx==3.4.2 numpy==1.26.4 nvidia-cusparselt-cu12==0.6.3 sympy==1.14.0 typing-extensions==4.14.0
```

以下每行都在两机同步执行，NODE 分别设为 0 和 1，MASTER 取首机内网 IP。同组命令全部退出并完成日志落盘后再进入下一组。每台八张卡，业务训练和性能 A/B 分开。检查点试验每步有真实反向传播，每个窗口包括最终写完、读回与全员同步，文件随后自动删除。Profiler 在最后一个 A/B 窗口结束后独立运行。

```bash
bash train.sh "$NODE" "$MASTER"
bash distributed_ab.sh "$NODE" "$MASTER" ab16
bash distributed_ab.sh "$NODE" "$MASTER" abcheckpoint --checkpoints
```

在节点 0 单独运行 CUDA 干扰与 vLLM，每次确认上一个程序正常退出。vLLM 使用本机生成的权重和 token，不依赖线上模型。依赖哈希在 vllm-sha256.txt。对照、注入、恢复保持请求计划不变。超出版本约束应拒绝使用该调度器适配。

```bash
python3 -B trials.py
bash inference/install.sh
mkdir infer
cp vllm-sha256.txt infer/
CUDA_VISIBLE_DEVICES=0 bash inference/run.sh --out infer/tp1 --clock-error-ns 50000000
CUDA_VISIBLE_DEVICES=0 bash inference/run.sh --out infer/paired --pairs --clock-error-ns 50000000
CUDA_VISIBLE_DEVICES=0,1 bash inference/run.sh --tp 2 --out infer/tp2 --clock-error-ns 50000000
CUDA_VISIBLE_DEVICES=0 bash inference/run.sh --plain --out infer/plain --clock-error-ns 50000000
CUDA_VISIBLE_DEVICES=0 bash inference/run.sh --blocks 256 --out infer/wide --clock-error-ns 50000000
```

### R1 Distill 真实权重验收

在同一套 vLLM 环境中使用离线快照。32B 对应 `deepseek-ai/DeepSeek-R1-Distill-Qwen-32B`，70B 对应 `deepseek-ai/DeepSeek-R1-Distill-Llama-70B`。版本及元数据摘要在 `inference/deepseek.py`，各分片 SHA-256 取自对应版本的 Git LFS 对象，见 `inference/shards.json`。只读取已完成下载、由测试账号独占的快照目录，测试中禁止替换文件。入口逐次核验配置、索引、分片集合、数据长度和完整内容。通过这些校验仅能证明快照身份。

每次在独立目录运行。以下为两卡配置，四卡和八卡需同步修改设备清单、TP 和任务名。时钟误差预算依据两端时钟观测配置。仅在空闲测试节点执行。

```bash
set -euo pipefail
umask 077
mkdir r1tp2
export CUDA_DEVICE_ORDER=PCI_BUS_ID CUDA_VISIBLE_DEVICES=0,1 NCCL_DEBUG=INFO
export NCCL_DEBUG_FILE="$PWD/r1tp2/nccl-%p.log"
bash inference/run.sh --deepseek --model "${SNAPSHOT:?}" --tp 2 --rounds 5 \
  --out "$PWD/r1tp2/r1tp2" --clock-error-ns "${CLOCK_ERROR_NS:?}" >r1tp2/runner.log 2>&1 &
runner=$!
python3 -B inference/worker_stats.py --pid "$runner" --out r1tp2/cpu.jsonl --duration 900 \
  --interval-ms 100 --start-ticks "$(awk '{print $22}' "/proc/$runner/stat")" &
observer=$!
status=0
wait "$runner" || status=$?
wait "$observer" || status=1
exit "$status"
```

固定输入 token、贪心生成、BF16、禁用自定义 AllReduce，不接线上请求。每轮六个请求，预热独立。另用新目录加 `--plain` 做同负载对照，保留调度观测，仅关闭 eTrace 事件发布。吞吐按各轮总输出 token 数除以各轮总耗时，TTFT 和 ITL 按进程内时间计算。对比时检查输出哈希、记录 CPU 采样遗漏和窗口边界。进程树中线程排队时间之和可能重叠，不能当作请求阻塞时长。每轮长尾样本少，报告原始数据和样本数。回传后按 [推理 Query 回放说明](replay/README.md) 做回执、持久化和诊断验证。

`inference/projection.cu` 单独测量 32B 的 `model.layers.0.self_attn.o_proj.weight`。按 safetensors 头部偏移提取形状为 5120×5120 的 BF16 原始数据，记录切片 SHA-256 和父分片摘要。使用合成激活，每卡按输入轴切片，FP32 汇总。最后一个可选参数指定在集合通信前插入延迟内核的本地卡号。每种长度记录预热、基线、注入和恢复。CUDA 事件覆盖的 AllReduce 时间包含排队和等待。

```bash
nvcc -std=c++20 -O3 -arch=sm_89 -I/usr/local/nccl_cuda_12.8/include \
  -L/usr/local/nccl_cuda_12.8/lib inference/projection.cu -lcublas -lnccl -o projection
mkdir projection8
CUDA_VISIBLE_DEVICES=0,1,2,3,4,5,6,7 NCCL_DEBUG=INFO NCCL_DEBUG_FILE="$PWD/projection8/nccl.log" \
  timeout -k 5s 150s ./projection "${BF16_PROJECTION:?}" 5120 8 5 >projection8/steps.jsonl
```

主机 Agent 准备见 [host/README.md](host/README.md)，预算验证见 [bpf/README.md](bpf/README.md)。在节点 1 将主机验收工作目录置于 host/，以独立进程测量常驻采样。loopback.py 只对新网络命名空间唯一的 lo 加入 netem，quota.py 只写刚创建的随机子 cgroup，要求控制器已经启用。不得修改根组、已有容器或管理网络。中断后按日志核实该子组为空并已移除。

```bash
host/isolated.sh python3 -B resident.py resident
host/isolated.sh taskset -c 16-19 python3 -B loopback.py netproof
host/isolated.sh taskset -c 24-27 python3 -B quota.py quota2
```

控制机回传及复核。已存在结果时新建目录，禁止用重试覆盖旧版本。初轮 training（不同设计）由归档 inputs/training-v1 提供，仅在需要重现两轮对照时执行。不要把不同试验当作重复样本。单独保留旧版 Query 和改版 Query，窗口取相同值再比较。

```bash
cd "$EVIDENCE"
python3 "$LAB_SRC/lab.py" trainproof ab16 abcheckpoint
PYTHONPATH="$LAB_SRC" python3 -c 'from lab import fetch; fetch("infer",0); fetch("trials",0); fetch("resident",1); fetch("netproof",1); fetch("quota2",1)'
bash "$LAB_SRC/replay/run.sh" "$EVIDENCE" trace16 replay/trace16
REPLAY_MODE=query REPLAY_BEFORE_MS=300 REPLAY_AFTER_MS=300 bash "$LAB_SRC/replay/run.sh" "$EVIDENCE" trace16 replay/trace16-fixed
REPLAY_MODE=fields bash "$LAB_SRC/replay/run.sh" "$EVIDENCE" trace16 replay/fields
python3 "$LAB_SRC/metrics.py"
python3 "$LAB_SRC/business.py"
python3 "$LAB_SRC/attribution.py" --root "$EVIDENCE"
python3 "$LAB_SRC/training_report.py" --root "$EVIDENCE"
python3 "$LAB_SRC/plot.py"
```

图形脚本依赖已有的 NumPy 和 Matplotlib。Query 回放需要本地已有的 etrace-cpp-builder 和 ClickHouse 24.8 镜像。脚本不开放外部服务端口。使用空目录执行，旧版重放需在对应源码版本下运行。保留两机清单、原始日志、JSONL、回执、Query、基线 SHA 与修复差异。验证全部数据和报告可重读后，仅清理本次唯一工作目录与控制套接字。归档内部包含私有标识，论文公开前做一致性去标识化。
