"""Plot only verified CSV aggregates, with units and independent populations labelled."""

import csv
import json
from pathlib import Path
import statistics

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np


def read(name):
    with Path(name).open() as fp:
        return list(csv.DictReader(fp))


def draw():
    plt.rcParams.update(
        {
            "axes.spines.top": False,
            "axes.spines.right": False,
            "font.size": 10,
            "axes.titleweight": "bold",
            "axes.titlepad": 13,
        }
    )
    teal, blue, red = "#007c74", "#245b9c", "#ad492b"
    fig, axes = plt.subplots(2, 2, figsize=(13, 9), layout="constrained")
    ax = axes[0, 0]
    paired = json.loads(Path("paired.json").read_text())
    paired["CUPTI"] = json.loads(Path("gpu-summary.json").read_text())["gpu_ab"]
    ax.axvline(1, color=red, ls="--", lw=1, label="1% reference")
    names = [
        "Resident / CUDA",
        "CUPTI / CUDA",
        "SDK / DDP",
        "SDK / AllReduce",
        "SDK / vLLM",
    ]
    for i, key in enumerate(("resident", "CUPTI", "ddp", "reduce", "vLLM")):
        row = paired[key]["throughput_loss" if key == "CUPTI" else "loss"]
        avg = row["mean"]
        ax.errorbar(
            [avg],
            [i],
            xerr=[[avg - row["low"]], [row["high"] - avg]],
            fmt="o",
            color=teal if i == 0 else blue,
            capsize=4,
        )
        ax.text(row["high"] + 0.45, i, f"{avg:.2f}%", va="center")
    ax.set_yticks(range(len(names)), names)
    ax.set_xlim(-0.8, 18.2)
    ax.set_ylim(4.5, -0.5)
    ax.legend(loc="upper right", frameon=False)
    ax.set(
        title="A    Capture overhead by workload",
        xlabel="Mean paired throughput loss (%)  ·  95% bootstrap CI",
    )
    ax = axes[0, 1]
    rows = read("nccl.csv")
    for n, color in [(1, blue), (2, teal)]:
        subset = sorted(
            (int(r["gpu_per_node"]) * n, float(r["busbw_GBps"]))
            for r in rows
            if int(r["nodes"]) == n
            and r["algorithm_request"] == "auto"
            and r["layout"] == "out"
            and r["op"] == "all_reduce"
            and int(r["size"]) == 16 << 20
            and r["validation"] == "PASS"
            and n * int(r["gpu_per_node"]) > 1
        )
        ax.plot(
            *zip(*subset),
            marker="o",
            color=color,
            label="One host" if n == 1 else "Two hosts / Socket",
        )
    ax.set(
        title="B    AllReduce at 16 MiB",
        xlabel="Total ranks",
        ylabel="nccl-tests busbw (GB/s)",
        xticks=[2, 4, 8, 16],
    )
    ax.set_ylim(bottom=0)
    ax.legend(frameon=False)
    ax = axes[1, 0]
    timeline = read("attribution/timeline.csv")
    for col, color, offset, label in (
        ("host_elapsed_ns", blue, -0.12, "Host call + sync"),
        ("duration_ns", teal, 0.12, "CUPTI kernel"),
    ):
        seqs = range(1, 6)
        ys = [
            statistics.median(
                int(r[col])
                for r in timeline
                if r["job"] == "trace16"
                and int(r["seq"]) == seq
                and int(r["injected_ns"]) == 0
            )
            / 1e6
            for seq in seqs
        ]
        ax.scatter([x + offset for x in seqs], ys, c=color, s=55, label=label)
    ax.set_yscale("log")
    ax.set_ylim(0.5, 350)
    ax.set(
        title="C    Peers during 120 ms delayed arrival",
        ylabel="Median duration (ms, log scale)",
        xlabel="Injected rank(s) across three collectives",
    )
    ax.set_xticks(list(seqs), ["Control", "0", "15", "1 + 14", "Recovery"])
    ax.legend(loc="center", frameon=False)
    ax = axes[1, 1]
    pairs = [r for r in read("paired.csv") if r["case"] == "checkpoint"]
    for p in pairs:
        ax.plot(
            [1, 2],
            [float(p["baseline_ns"]) / 1e6, float(p["trial_ns"]) / 1e6],
            color=teal,
            marker="o",
            alpha=0.67,
        )
    ax.set_xticks([1, 2], ["Synchronous", "Asynchronous"])
    ax.set_xlim(0.7, 2.3)
    ax.set(
        title="D    DDP parameter snapshots · 12 pairs",
        ylabel="48 steps incl. readback and final fence (ms)",
        xlabel="One snapshot per window on each of 16 ranks",
    )
    for ax in axes.flat:
        ax.grid(axis="y", alpha=0.17)
    fig.suptitle("eBPFTrace   /   L20 experiments", fontsize=17, fontweight="bold")
    fig.savefig("comparison.png", dpi=170)
    plt.close(fig)
    fig, axes = plt.subplots(1, 2, figsize=(11, 4.7), layout="constrained")
    values = read("peer.csv")
    for i, ax in enumerate(axes):
        mat = np.full((8, 8), np.nan)
        for r in values:
            if (
                int(r["host"]) == i
                and int(r["bytes"]) == 16 << 20
                and r["status"] == "PASS"
            ):
                mat[int(r["src"]), int(r["dst"])] = float(r["GBps"])
        im = ax.imshow(mat, vmin=0, vmax=30, cmap="viridis")
        for (x, y), v in np.ndenumerate(mat):
            if np.isfinite(v):
                ax.text(
                    y,
                    x,
                    f"{v:.1f}",
                    color="white" if v < 18 else "black",
                    ha="center",
                    va="center",
                    fontsize=8,
                )
        ax.set(title=f"Host {i}", xlabel="Destination GPU", ylabel="Source GPU")
    fig.colorbar(im, ax=axes, label="GB/s")
    fig.suptitle("Directed CUDA peer copies   /   16 MiB", fontweight="bold")
    fig.savefig("peer.png", dpi=170)
    plt.close(fig)


if __name__ == "__main__":
    draw()
