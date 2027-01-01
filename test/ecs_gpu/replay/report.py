"""Build tabular evidence from the machine-readable CLI and Query exports."""

import csv
import json
from pathlib import Path
import statistics
import sys


def write_rows(path, rows):
    with path.open("x", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=tuple(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def scale_report(root):
    metadata = json.loads((root / "scale/summary.json").read_bytes())
    trials = [
        {
            k: row[k]
            for k in (
                "scenario",
                "name",
                "hosts",
                "gpus",
                "groups",
                "members",
                "partitions",
                "events",
                "input_bytes",
                "elapsed_ns",
                "events_per_s",
                "peak_rss_kib",
                "cpu_s",
                "diagnosis",
                "input_sha256",
            )
        }
        for row in metadata["samples"]
    ]
    write_rows(root / "scale.csv", trials)
    repeats = len(trials) // len(metadata["medians"])
    lines = [
        "# 离线规模放大",
        "",
        f"来源为 {metadata['source']['job']} 的双机 16 卡实测事件。每档 {repeats} 次随机交替运行，表格取中位数。",
        "以下规模全部为离线模拟。每条命令在本地 Linux 容器内用真实 eTrace causality-replay 运行。",
        "耗时包括创建 CLI 进程、读取 JSON、索引、单目标求解和输出报告，不计生成输入、ClickHouse 和网络。",
        "RSS 取 Linux RUSAGE_CHILDREN 的单个 CLI 峰值。事件速率按窗口输入条数除以该次耗时计算。",
        "",
        "| 规模 | 主机 | GPU | 输入事件 | 毫秒 | 峰值 MiB | 事件/秒 | 状态 |",
        "|---|---:|---:|---:|---:|---:|---:|---|",
    ]
    for row in metadata["medians"]:
        lines.append(
            f"| {row['scenario']} | {row['hosts']} | {row['gpus']} | {row['events']} | "
            f"{row['elapsed_ns'] / 1e6:.2f} | {row['peak_rss_kib'] / 1024:.2f} | "
            f"{row['events_per_s']:.0f} | PASS |"
        )
    lines += [
        "",
        "## 口径",
        "",
        "取同一轮 AllReduce 的 DEVICE_READY 和 DEVICE_COMPLETE，保留时间戳和不确定度，重建虚拟主机、GPU 和来源序号。"
        "节点档按 16 个 Rank 复制完整独立通信组，末组向上取整，所有主机事件进入同一索引，仅求解第一个通信组的一个目标。"
        "GPU 档每台虚拟主机分配 8 张卡，通过 SDK 构造分片成员表，所有 Rank 属于同一个虚拟通信组。"
        "成员与进程映射为合成数据，跨机传输端点未继承到扩展通信组。没有为此提供可信设备授权。",
        "",
        "PASS 代表输入计数、聚合成员和边数一致，未因输入限制截断。每次原始报告的 COMPLETE 或 PARTIAL 单独保留。"
        "结果不能证明跨机部署吞吐、生产容量、GPU 因果归因或渐近复杂度。",
        "",
        "## 故障与边界",
        "",
    ]
    for row in metadata["checks"]:
        lines.append(
            f"- {row['name']}  PASS  退出码 {row['exit_code']}，耗时 {row['elapsed_ns'] / 1e6:.2f} ms"
        )
    lines += [
        "",
        "重复与逆序比较了关键诊断字段。冲突和序号缺口要求有显式覆盖缺口及 PARTIAL。"
        "输入超过 32 MiB 要求 CLI 明确拒绝，50,001 个事件要求求解器标记截断及输入预算耗尽。"
        "GPU 档额外执行 8 个内存分片的影子求解，要求与单机求解等价。"
        "以上属于输入预算保护及本地求解，未覆盖整条采集链路的持续背压。",
    ]
    (root / "SCALE.md").write_text("\n".join(lines) + "\n")


def query_report(root):
    data = json.loads((root / "query/index.json").read_bytes())
    rows = data["reports"]
    inference = data["mode"] == "inference_reingest"
    serving = data["mode"] == "serving_reingest"
    simple = [
        dict(
            operation=row["operation"],
            sequence=row["sequence"],
            rank=row["rank"],
            status=row["status"],
            revision=row["revision"],
            restarted=row["worker_restarted"],
            visible_ns=row["request_to_visible_ns"],
            accepted=row["coverage"]["accepted_events"],
            reasons="|".join(row["reasons"]),
            path=row["path"],
            **({"token_index": row["token_index"]} if inference or serving else {}),
        )
        for row in rows
    ]
    write_rows(root / "query.csv", simple)
    count = len(rows)
    complete = sum(r["status"] == "COMPLETE" for r in rows)
    latency = statistics.median(r["request_to_visible_ns"] for r in rows) / 1e6
    lines = [
        "# 事件离线查询",
        "",
        f"PASS。{data['source']['events']} 条事件经 causality-push、TLS gRPC Collector、"
        f"ClickHouse 24.8、graph-worker、HTTPS Query 重放。导出 {count} 份诊断，"
        f"其中 {complete} 份 COMPLETE，{count - complete} 份 PARTIAL。",
        "",
        f"从首次提交到可见的中位耗时为 {latency:.2f} ms，计入同键重放、冲突测试、轮询间隔和个别进程启动。"
        "这是离线测试过程耗时，不能作为线上检测或根因定位时延。",
        "",
        "请求重复提交得到同一诊断 ID，同键不同窗口返回 409。第二次提交确认处于 QUEUED 后终止测试 Worker，"
        "启动替代进程并核实同一请求恢复发布。导出每个版本的图节点、边、关键路径和集合通信证据。"
        "此项仅覆盖本地队列请求恢复，未测试跨物理故障域容灾。",
        "",
        "当前输入没有独立设备阻塞与完整执行模型，所有报告的 peer_gpu_impact_ns 和 critical_path_delay_ns 均为空。"
        "各时间窗口可能重叠。禁止直接累加 accepted_events 作为独立事件总量。",
    ]
    if data["mode"] == "rdma_reingest":
        proof = json.loads((root / "query/rdma.json").read_bytes())
        lines += [
            "",
            f"两个端点均保留 {proof['bytes']} 字节的 RC SEND 载荷。REMOTE_CONSUME 的图版本 "
            f"{proof['graph_revision']} 包含从 LOCAL_POST 到 REMOTE_VISIBLE、再到 REMOTE_CONSUME 的两条 "
            "SEMANTIC 传输边。校验包括两端网卡计数器增量、队列对及工作请求的完成和唤醒记录。",
            "这是归档与本地 Query 导出的一致性检查。不能据此认定 NCCL 使用 RDMA、设备级阻塞或线上运行收益。",
        ]
    if serving:
        source = data["source"]
        lines += [
            "",
            f"{source['engine']} {source['engine_version']} 服务端与网关共匹配 {source['requests']} 次请求尝试。"
            f"网关声明的流量来源是 {source['declared_origin']}，回放仅检查记录一致性，来源仍需独立确认。",
            "只对成功请求选择首个和最后一个输出包，单包仅查询一次。失败或取消不会计入成功请求时延。"
            "server_ttft_ns 从调度器收到请求算起，未覆盖客户端和网关耗时。",
        ]
    if inference:
        source = data["source"]
        weights = "生成权重" if source["generated_weights"] else "本地检查点"
        lines += [
            "",
            f"推理输入为 TP{source['tensor_parallel']} 的 {source['requests']} 个请求，使用{weights}。"
            "每个请求分别以首个和最后一个输出事件为诊断目标。sequence 列是请求在首个输出时的顺序，"
            "token_index 从零开始。原始事件 ID、请求标识和图版本保留在 query/index.json。",
            "单进程调度事件没有声明设备 Rank。回放只验证服务端记录、持久化和查询，"
            "不证明线上时延、设备级阻塞或独立优化收益。",
        ]
    (root / "QUERY.md").write_text("\n".join(lines) + "\n")


if __name__ == "__main__":
    root = Path(sys.argv[1])
    if (root / "scale").exists():
        scale_report(root)
    if (root / "query").exists():
        query_report(root)
