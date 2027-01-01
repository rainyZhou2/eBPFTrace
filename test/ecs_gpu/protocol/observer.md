# NCCL Ring 协议等待观测器

仅用于 Linux L20 隔离实验。每个进程独占一张卡，使用同一个通信组和一个显式 CUDA stream。每个测量窗口只提交一次未分组的 2 或 16 rank FP32 Sum AllReduce，固定 Ring 和 Simple，禁用 CUDA Graph。进程监督器需要设置整体超时。不得用于线上工作负载或替换系统库。

## 构建和回滚

使用 [prepare.sh](../prepare.sh) 中锁定的 NCCL v2.29.3-1 官方归档，SHA-256 为
`d1dffc5e9dd059985704f98ff3d8b7e6cf62d20c10a181d427a4e3233f8148f1`。
在私有目录将同一份经验证的归档完整解压两次，分别设置 `BASE` 和 `MEASURED` 指向两份源码根目录。不要共享硬链接或已有构建目录。下列命令从仓库根执行。

```bash
set -eu
umask 077
NCCL_SOURCE="$BASE" python3 -B -m unittest discover -s test/ecs_gpu/protocol -p test_patch.py -v
python3 test/ecs_gpu/protocol/patch.py "$MEASURED"
for tree in "$BASE" "$MEASURED"; do
  make -C "$tree/src" -j24 lib CUDA_HOME=/usr/local/cuda-12.8 \
    NVCC_GENCODE='-gencode=arch=compute_89,code=sm_89' ONLY_FUNCS='AllReduce Sum f32 RING SIMPLE'
  sha256sum "$tree/build/lib/libnccl.so.2"
done
nm -D "$MEASURED/build/lib/libnccl.so.2" | grep ncclEtraceWait
```

两份构建使用相同工具链。普通集合 kernel 限定 SM89 和上述函数，上游独立的 symmetric 构建规则保持原样。受限构建对其他函数可能分派空操作。测试进程必须设置 `NCCL_ALGO=Ring`、`NCCL_PROTO=Simple`，逐次验证结果并核实实际加载路径、ELF 摘要、NCCL 版本、网络与通道掩码。保留系统原版和未插桩同源两组独立对照。任一补丁或构建失败都应丢弃该临时树。回滚时退出测试进程，移除任务私有加载路径，使用系统原版重新启动。

默认构建保留 v1 的接收观测。需要额外观察发送和空片时，在第三份干净的相同源码上显式使用 v2。

```bash
python3 test/ecs_gpu/protocol/patch.py --duplex "$DUPLEX"
make -C "$DUPLEX/src" -j24 lib CUDA_HOME=/usr/local/cuda-12.8 \
  NVCC_GENCODE='-gencode=arch=compute_89,code=sm_89' ONLY_FUNCS='AllReduce Sum f32 RING SIMPLE'
sha256sum "$DUPLEX/build/lib/libnccl.so.2"
```

## 双机运行和复核

按[双机准备步骤](../README.md)设置控制机变量与主机私有目录。将 `protocol/` 中的运行脚本保留在私有目录的同名子目录，不修改系统加载器路径。三个源码目录相对于远端工作目录分别为 `baseline`、`measured` 和 `duplex`。仅在两台机器的 16 张卡均空闲时执行。控制机使用独立的新目录，先后运行原版、同源未插桩、接收观测、双向观测。失败时保存两端目录与错误流，重试使用新作业名。

```bash
set -eu
umask 077
export PYTHONPATH="$LAB_SRC:$PWD/sdk/framework"
mkdir -m 700 "$ARCHIVES"
cd "$ARCHIVES"
for job in vendor2 baseline2 measured2 vendorf16 baselinef16 measuredf16; do
  python3 -B "$LAB_SRC/protocol/launch.py" "$job"
done
python3 -B "$LAB_SRC/protocol/launch.py" measuredf162 --duplex
python3 -B "$LAB_SRC/protocol/analyze.py" . --out pair.json
python3 -B "$LAB_SRC/protocol/analyze.py" . --jobs vendorf16 baselinef16 measuredf16 --out receive.json
python3 -B "$LAB_SRC/protocol/analyze.py" . --jobs vendorf16 baselinef16 measuredf162 --out duplex.json
```

作业名由版本和运行编号组成。数字后缀代表两台主机各 1 个 rank，`f16` 加可选编号代表每台 8 个 rank。每个进程使用一张卡。控制机只转发通信组 ID 和开始时间，载荷走主机私网。每项实验先预热一次，再做 6 轮前对照、迟到和恢复，迟到方在首尾 rank 之间交替，每次推迟 250 ms。所有 rank 均验证 4 MiB FP32 结果。

分析时分别保留各非迟到 rank 的 CUDA Event 与主机同步时长，计算迟到样本减去前后对照均值的有符号差。16 卡产生的 90 个样本共享 6 次注入，不能当作 90 次独立试验。按通道核对物理环、相邻 rank 和收发步序。按类别比较对照最大值只描述本次分布，不构成显著性检验。若 SDK 掩码不可用，只能报告插桩实验的本机观测。请保留时间校准偏差、缺失与失败记录。

## 双机 eRDMA 验收

默认模式禁用 NCCL IB，跨机 Ring 连接仍须得到 `NET/Socket/0` 记录。双机各有独立的 `erdma_0:1` 和 `erdma_1:1` 时，另将 [probe.py](../fabric/probe.py) 部署为私有工作目录的 `fabric/probe.py`。在空目录为三种库分别启动新作业，采集和分析均显式使用 `--erdma`。

```bash
python3 -B "$LAB_SRC/protocol/launch.py" vendorf161 --erdma
python3 -B "$LAB_SRC/protocol/launch.py" baselinef161 --erdma
python3 -B "$LAB_SRC/protocol/launch.py" measuredf161 --erdma --duplex
python3 -B "$LAB_SRC/protocol/analyze.py" . --erdma \
  --jobs vendorf161 baselinef161 measuredf161 --out erdma-duplex.json
```

每个进程仅暴露一张 GPU，CUDA 本地编号固定为 0，NVML 编号与物理卡位置对应。eRDMA 运行要求 `NCCL_NET=IB`，固定两张 HCA、禁止合并网卡、每条发送连接使用一个 QP。控制机仍走已认证的 SSH，会合引导可走 eth0。节点在启动进程前和退出后采集两张网卡的设备、启动标识和原生字节计数器，归入各自主机的 `counters/` 目录。

离线审核要求归档清单、控制器、每个 rank 的日志和事件身份一致。按通信组、通道、连接编号、发送及接收 rank 匹配真实 IB 路径，独立记录收发端口。交叉检查 QP 数量、物理 PCI 地址、端口活动和覆盖测量窗口的时间范围。任一 Socket 数据路径、丢失的 IB 连接、冲突的发送 QP 或跨组路径变化均拒绝通过。报告中的 `RING_IB_ROUTES_VERIFIED` 仅覆盖本轮通信路径。端口计数器可包含其他流量，无法证明 GPUDirect、每个消息的字节归属，或将整个设备等待时长归因于 RDMA。

## 导出契约

仅插桩库增加以下 C 符号。起止必须在相同主机线程、当前设备和非空 stream，使用同一非零、每操作唯一的 nonce。调用方持有缓冲区，容量单位是 uint64_t，至少为 `16 + 4096 * 12`。Begin 和 End 都在指定 stream 上执行校准核并同步。Begin 之前排空先前任务，在 AllReduce 返回并同步后再调用 End，单独记录操作耗时。若启用了 CUPTI 覆盖证明，End 后仍需应用正常完成的上下文同步作为关闭水位。

```c
int ncclEtraceWaitBegin(uint64_t nonce, void* stream);
int ncclEtraceWaitEnd(uint64_t nonce, void* stream, uint64_t* out, size_t capacity_words);
```

返回 0 代表接口成功。负数依次表示参数错误（−1）、忙或嵌套（−2）、所有者不符（−3）、时钟或头部错误（−4）。正整数为 CUDA 错误。任何非零返回都应停止本次实验并保存失败原因。返回 0 仍需审核以下内容。

| 字位置 | 内容 |
| --- | --- |
| 0–7 | 版本 1 或 2、nonce、尝试记录数、丢弃数、无效标记、进入掩码、完成掩码、进入 block 数 |
| 8–10、11–13 | 前、后两组三元组，分别为 CLOCK_REALTIME 下界（ns）、设备 %globaltimer、CLOCK_REALTIME 上界（ns） |
| 14–15 | 本地 rank、总 rank 数 |
| 16 起每 12 字 | nonce、通道及类型、rank、对端 rank、目标 step、首次失败值、末次失败值、满足值、失败次数、起始 tick、终止 tick、元素数 |

行数超过 4096 时只能读取前 4096 行，并拒绝整次测量。丢弃、无效、重复、越界、身份不符、缺漏、时钟矛盾或通道掩码不一致时，禁止生成阻塞结论。CPU 契约测试只替换计时、原子和 CUDA 边界，可通过 `WAIT_TEST_FLAGS` 分别启用 ASan/UBSan 和 TSan。CPU 结果不证明 GPU 上的协议行为。

## v2 双向记录

v1 的通道字段直接记录物理通道，只有类型 0。v2 用 `channel | (kind << 8)`，通道范围为 0–63。掩码仍只标记物理通道。接收等待线程为 `tid=0`，发送等待线程为 `tid=1`。每个方向的 `waitPeer` 调用即使零次轮询失败也会生成一行。

| kind | 读取的协议值 | 对端 | 元素数 |
| --- | --- | --- | --- |
| 0 | 接收 tail | ring.prev | 正数 |
| 1 | 发送 head + NCCL_STEPS | ring.next | 正数 |
| 2 | DirectWrite 发送端交换槽是否已取得有效值 | ring.next | 0 |
| 3 | 空片接收 tail | ring.prev | 0 |
| 4 | 空片发送 head + NCCL_STEPS | ring.next | 0 |

该版本的 `NCCL_STEPS=8`，目标 step 按每个通道、每个方向递增 2。合并 0 和 3 核对接收步序，合并 1 和 4 核对发送步序。收发可同时等待，跨线程的行顺序只反映日志槽分配顺序。类型 2 只出现在实际使用 `sendAcceptor` 且交换槽存在时，每通道至多一条，早于发送信用检查。它仅保留 0 或 1，目标和成功值均为 1，不保存指针，不参与 step 和载荷求和。该握手依赖 IPC 注册，缺席时不能证明其等待时长为零。

## 度量边界

`all_reduce.h` 的 Ring 路径用 `FanSymmetric<1>`，接收和发送均使用连接 0。非空数据片须先通过 `waitPeer`，随后工作线程在 `subBarrier` 汇合。失败轮询只依据原始 volatile 加载，进入循环前的缓存值不算作一次失败。一次检查没有失败时，失败值和等待端点均为零。一次失败仅保留起点，终点为零。

一个有效区间至少包含两次失败。起点位于首次失败加载之后，终点位于末次失败加载之前，最终满足条件的加载不增加时长。按通道合并所有已测类别的区间，再求全部物理通道的交集，保留原始 tick 和校准范围。同卡交集只给出插桩运行中这些协议等待点共同受阻的时间下界。它仍可能包含调度暂停和探针开销，也不能区分网络和上游计算。不同方向的对端可以不同，共同受阻不能直接归给单个迟到 rank。跨机时序归因另需独立时钟误差界、CUPTI 绑定、完整活动覆盖与 [证据签发](../../../docs/gpu-adapters.md#native-nccl-wait-witnesses)。训练收益需独立业务实验。

## CUPTI 核时长复核

```bash
PYTHONPATH=test/ecs_gpu python3 -B test/ecs_gpu/protocol/kernel_audit.py "$ARCHIVES" \
  vendor2 baseline2 measured2 vendorf16 baselinef16 measuredf16 measuredf162
```

审计结果以 JSON 输出到标准输出。每个作业单独校验原始事件、终止回执、GPU 身份和主机作用域内 READY 与内核的一一绑定。每轮排除主动迟到的 rank，按其余各 rank 计算迟到轮核时长减去前后对照平均值，保留负数。只有完成回调上界严格早于内核结束下界才算确定提前。`KERNEL_TIMINGS_ONLY` 表示核时长统计，不证明设备等待。任一作业无法核实则标为 `UNVERIFIED`，不提供该作业的差值，命令退出码为 2。
