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

将 `ring16` 和 `tree16` 分别传给 `run.py` 和 `verify.py` 可限定原版 NCCL 的 AllReduce 算法，其他集合操作保留默认选择。保留运行清单、NCCL 日志、原始活动和两组 Query 导出。用相同目标和时间窗口检查 `nccl_proxy_early_completion`，不要将回调时间差当作损失时间。使用 [Ring 协议观测器](protocol/observer.md) 另行测量设备上实际失败的等待条件。使用 [DDP 独立复验](../../benchmark/nccl/benefit/README.md) 在无探针、无注入的两台主机上评估优化，不能将通信实验中的可控延迟当作训练收益。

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

### 训练与设备采集开销

按 [训练 SDK 说明](../../sdk/framework/inference/README.md#bound-host-training-phases) 构建可选的原生库。预先记录两机相同的库摘要、CPU 放置及试验顺序。去掉 `--native-library` 可恢复原始回调。每个作业用独立名称，在每台机器的工作目录运行。需要验证 IB 时先运行 [HCA 快照](fabric/README.md)，只在本次作业期间独占相应设备，将两个端口的前后快照分别放入归档内 `counters/<HCA>-before.json` 与 `counters/<HCA>-after.json`，再回传。缺少这些快照时下方 IB 验收会失败。

```bash
export NCCL_NET=IB NCCL_IB_DISABLE=0 NCCL_IB_HCA='=erdma_0:1,erdma_1:1'
bash distributed_ab.sh "$NODE" "$MASTER" abnative --native-library "${LIBRARY:?}" --steps 100
cd "$EVIDENCE"
python3 "$LAB_SRC/business.py" --training-job abnative --steps 100 \
    --native-sha256 "${PIN:?}" --hca erdma_0:1 --hca erdma_1:1
```

默认每臂先预热 12 步，再测 100 步。可通过 `--steps` 选取 100 至 500 步。显式传入 `--cpu-plan` 时，参数为 8 个整数数组组成的 JSON，按本地 rank 排列。各数组前部为工作线程 CPU，倒数第三和倒数第二项供采集子进程和发布线程继承，末项为训练线程 CPU。先按 GPU 所在 NUMA 节点选择互不重叠的物理核，排除同核超线程。两臂保持相同的训练放置。仅在 CPU 布局合适的专用主机上启用。测量输出含最慢 rank 的窗口时长、每步最慢 rank 的 P99 和包含采集器启动、预热、关闭的整段会话。吞吐损失以 12 个随机配对为统计单位，95% 区间上限不超过 1% 才达标。异常、丢失、跨 rank 误配或结果不一致时拒绝出分。

使用 `--reuse-collector` 时每个 rank 启动一个独立接收进程。每个观测窗口使用新的数据套接字、发送器和文件，关闭确认后才进入下一窗口。对照窗口的接收进程空闲。此时 `session_ns` 包含单个窗口的打开、预热、训练与关闭，进程启动和退出另记在 `receiver.json`。去掉该参数恢复逐窗口启动。任何断开、超时或未排空都使本次试验无效。

稳定性验收使用预先指定的四个独立作业和固定 CPU 放置。按上文保存每次两端的设备计数器、NCCL 日志、摘要与原始文件。控制机在归档目录运行以下命令。脚本逐一校验通信组、事件序号与所有权、关闭回执和进程放置。分别报告单轮、合并配对以及按启动批次再按配对重采样的区间。每轮和分层区间的吞吐损失上限都不超过 1% 才标记为稳定。

```bash
python3 "$LAB_SRC/training_stability.py" abrun1 abrun2 abrun3 abrun4 \
    --steps 500 --native-sha256 "${PIN:?}" --hca erdma_0:1 --hca erdma_1:1
```

控制机可预先登记一个无符号 64 位种子。四次启动分别传入相同的 `--schedule-seed` 和从 0 到 3 的 `--restart`，两机保持一致。复核时给 `training_stability.py` 传入同一 `--schedule-seed`，作业按启动顺序列出。四轮的首臂均衡，每轮保持六对先开、六对先关。省略两项参数沿用旧归档的顺序。

测量环境波动时，两机以相同的 `--steps` 和 `--cpu-plan` 参数另跑 `--noise-control`，两臂均关闭采集，不指定原生库或常驻接收器。用 `business.py --training-job abnoise --noise-control --steps 500 --hca erdma_0:1 --hca erdma_1:1` 复算。这份报告只用于评估波动，不得从实测开销中扣除。

#### 训练、CUPTI 与 NCCL 同进程联合采集

本试验要求两台独占的八卡主机、各两个独立 IB 端口以及预先核验的 GPU UUID 和 NVML 序号顺序。预先固定种子、步数、CPU 布局、环境和三个动态库的 SHA-256。采集臂在 CUDA 初始化前启用完整 Activity 和原生 NCCL 插件，训练阶段单独保留发送回执。每个 rank 只暴露一张卡。对照臂使用新的进程和通信组，禁止继承探针。每臂先预热再计时，会话耗时另报，包含初始化和排空。第一次运行先用独立目录做一次 100 步双臂试跑，检查日志格式、采集完整性和空间，禁止计入正式样本。

按 `restart=0..3`、`pair=0..11`、`side=0..1` 嵌套顺序执行。每臂在两机同步运行以下命令，确认两端成功退出后再启动下一臂。一个完整矩阵每台机器共启动 96 次。使用短路径的私有工作目录，避免超过 Unix 套接字路径长度。保持部署时的工作目录结构，`LIBRARY` 取原生训练库绝对路径。

```bash
job="abj${seed}r${restart}p${pair}a${side}"
bash distributed_ab.sh "$NODE" "$MASTER" "$job" --joint \
  --schedule-seed "$seed" --restart "$restart" --pair "$pair" --side "$side" \
  --steps 500 --cpu-plan "$CPU_PLAN" --native-library "$LIBRARY"
```

在控制机独立目录中按 `ROOT/节点序号/作业名/` 保存两端原件及清单，节点序号取 0、1。先核对传输摘要，保留所有 rank 目录、启动和 NCCL 日志。单个 rank 的 GPU 事件文件上限 256 MiB，设备覆盖回执上限 50,000 条活动。遇到超限或缺失时保留完整失败样本。不得截断、降采样或用计时模式补齐。

```bash
python3 "$LAB_SRC/joint_review.py" "$ROOT" --schedule-seed "$seed" --steps 500 \
  --libraries "$TRAINING_SHA256" "$CUPTI_SHA256" "$NCCL_PROFILER_SHA256" \
  --hca erdma_0:1 --hca erdma_1:1
```

复核程序按进程、流序、命令、训练阶段、通信组和 NCCL 通道掩码核验，跨 rank 核对集合操作及最终参数。证据不一致时拒绝计算，任一负载未达到上面的稳定性门槛时返回非零。该试验覆盖到本地原始接收端。端口路由、通道参与和代理回调无法单独证明 GPUDirect、全通道阻塞或 GPU 净损失。Agent、eBPF、后端并发运行的总开销及无探针的独立收益需要另行实测。回退时去掉 `--joint` 并恢复原训练参数，历史记录单独核验。

#### 独立 CUPTI 微基准

在全新目录分别使用 `python3 -B trials.py` 和 `python3 -B trials.py --timing-only`。输出目录分别为 `trials` 和 `timing`。回传后分别调用 `metrics.ab(host)` 和 `metrics.ab(host, "timing", timing_only=True)`。每臂 38 步，前 6 步只预热。每个采集步都须有完整的 H2D、D2D、内核、D2H 活动和关闭回执。计时模式必须携带模式标识，禁止将其结果计入完整因果模式验收。

完整模式还要运行 `python3 "$LAB_SRC/full_proof.py" "$EVIDENCE" trials`。两机分别检查 12 个配对中的采集窗口和 6 个单列压力窗口。包括每步的 API、设备操作、事件记录和完成时序、流顺序、等待与门控、覆盖心跳及回执。该校验针对固定的 GPU 试验程序，不能推断其它负载或 NCCL 内部所有通道都有相同覆盖。查询导出见[离线回放](replay/README.md)。

在独立诊断进程中，可对比只开内核和内存拷贝的 CUPTI 与开启全部 Activity 类型的 CUPTI。两者都不加载 eTrace 发布器，不计入 SDK 性能验收。保持 GPU、CPU 放置、运行库和原始内核一致。在已准备的远端工作目录构建并分别执行，再按原有方式回传 `refdevice` 和 `refactivities`。控制机执行 `python3 "$LAB_SRC/reference_report.py" "$EVIDENCE" device 0`，替换模式和节点号即可核查其余组合。

```bash
cuda=/usr/local/cuda-12.8
./cxx -std=c++20 -O2 -Wall -Wextra -Wpedantic -fPIC -shared -pthread \
    -isystem "$cuda/include" -isystem "$cuda/extras/CUPTI/include" cupti_reference.cpp \
    -L"$cuda/extras/CUPTI/lib64" -lcupti -ldl -o libreference.so
python3 -B trials.py --reference device
python3 -B trials.py --reference activities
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

需要独立的回环 API 服务、70B 双机 P/D、V4 FP8 或 R1-0528 INT4 时使用[固定版本服务验收入口](inference/README.md)。该入口与下方离线调度测试的依赖环境分开。

在同一套 vLLM 环境中使用离线快照。32B 对应 `deepseek-ai/DeepSeek-R1-Distill-Qwen-32B`，70B 对应 `deepseek-ai/DeepSeek-R1-Distill-Llama-70B`。版本及元数据摘要在 `inference/snapshots.json`，各分片 SHA-256 取自对应版本的 Git LFS 对象，见 `inference/shards.json`。只读取已完成下载、由测试账号独占的快照目录，测试中禁止替换文件。入口逐次核验配置、索引、分片集合、数据长度和完整内容。通过这些校验仅能证明快照身份。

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
