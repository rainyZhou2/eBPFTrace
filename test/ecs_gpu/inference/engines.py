# SPDX-License-Identifier: Apache-2.0
"""Fixed offline engine profiles for isolated, eight-GPU Linux hosts."""

from dataclasses import dataclass
from importlib import metadata
import ipaddress
import json
import os
import re
import subprocess
import sys


@dataclass(frozen=True)
class Engine:
    package: str
    version: str
    nodes: int


PD = "r1-70b-pd"
NIXL = "0.9.0"
PROFILES = {
    "r1-70b": Engine("vllm", "0.18.1", 1),
    PD: Engine("vllm", "0.18.1", 2),
    "v4-flash-fp8": Engine("sglang", "0.5.22", 1),
    "r1-0528-int4": Engine("vllm", "0.18.1", 2),
}
PRIVATE = tuple(map(ipaddress.IPv4Network, ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16")))
DEVICES = "0,1,2,3,4,5,6,7"


def private_address(value):
    if not any(ipaddress.IPv4Address(value) in net for net in PRIVATE):
        raise ValueError("worker addresses must be RFC1918 IPv4")
    return value


def service_name(profile, run_id, rank):
    if not re.fullmatch("[a-z0-9][a-z0-9-]{0,47}", run_id or ""):
        raise ValueError("require --run-id of 1..48 lowercase letters, digits or hyphens")
    name = f"etrace-{profile}-{run_id}"
    if profile == PD:
        return name + ("-prefill", "-decode")[rank]
    return name


def headless(args):
    return args.profile == "r1-0528-int4" and args.node_rank == 1


def validate_topology(args):
    if PROFILES[args.profile].nodes == 1:
        if args.nodes or args.nic or args.node_rank is not None or args.master_port:
            raise ValueError("single-node profile cannot configure worker networking")
        return
    if not args.nodes or len(set(args.nodes)) != 2:
        raise ValueError("requires two distinct private IPv4 addresses")
    for node in args.nodes:
        private_address(node)
    if args.node_rank not in (0, 1) or not re.fullmatch(
        "[a-zA-Z0-9][a-zA-Z0-9_.-]{0,14}", args.nic or ""
    ):
        raise ValueError("requires --node-rank and --nic")
    if args.master_port == args.port:
        raise ValueError("master and API ports must be distinct")


def inventory(profile, output):
    devices = []
    for line in output.splitlines():
        index, uuid, name, capability, total, free, driver = map(str.strip, line.split(","))
        if not re.fullmatch(r"GPU-[a-fA-F0-9-]{36}", uuid):
            raise ValueError("invalid GPU UUID")
        if profile == "v4-flash-fp8":
            if capability != "9.0" or not name.startswith(("NVIDIA H100", "NVIDIA H200")):
                raise ValueError("V4-Flash FP8 profile requires Hopper H100/H200, not L20/SM89")
        elif capability not in ("8.0", "8.6", "8.9", "9.0", "10.0"):
            raise ValueError("unqualified CUDA compute capability")
        if int(total) < 44000 or not 0.95 * int(total) <= int(free) <= int(total):
            raise ValueError("requires idle GPUs with at least 44000 MiB each")
        devices.append(
            dict(
                index=int(index),
                uuid=uuid,
                name=name,
                sm=capability,
                total_mib=int(total),
                free_mib=int(free),
                driver=driver,
            )
        )
    if (
        len(devices) != 8
        or {gpu["index"] for gpu in devices} != set(range(8))
        or len({gpu["uuid"] for gpu in devices}) != 8
        or len({gpu["name"] for gpu in devices}) != 1
    ):
        raise ValueError("requires eight distinct identical GPUs on each host")
    return devices


def query(*argv, env=None):
    return subprocess.check_output(argv, text=True, env=env, timeout=30, stdin=subprocess.DEVNULL)


def runtime(args):
    if sys.platform != "linux" or os.environ.get("CUDA_VISIBLE_DEVICES") != DEVICES:
        raise ValueError(f"requires Linux and CUDA_VISIBLE_DEVICES={DEVICES}")
    devices = inventory(
        args.profile,
        query(
            "nvidia-smi",
            "--query-gpu=index,uuid,name,compute_cap,memory.total,memory.free,driver_version",
            "--format=csv,noheader,nounits",
        ),
    )
    if query("nvidia-smi", "--query-compute-apps=pid", "--format=csv,noheader,nounits").strip():
        raise ValueError("active GPU processes on test node")
    if args.nodes:
        route = json.loads(query("ip", "-j", "-4", "route", "get", args.nodes[1 - args.node_rank]))
        if (
            len(route) != 1
            or route[0].get("dev") != args.nic
            or route[0].get("prefsrc") != args.nodes[args.node_rank]
        ):
            raise ValueError("worker route does not match requested private NIC and rank")
    engine = PROFILES[args.profile]
    if metadata.version(engine.package) != engine.version:
        raise ValueError(f"requires {engine.package}=={engine.version} in an isolated environment")
    # Verify visibility from an isolated interpreter without retaining a CUDA
    # context in the supervisor or inheriting the offline runner's PYTHONPATH.
    packages = json.loads(
        query(
            sys.executable,
            "-I",
            "-B",
            "-c",
            "import json, sys, torch; from importlib.metadata import version; "
            "print(json.dumps(dict(version=version(sys.argv[1]), torch=torch.__version__, "
            "cuda=torch.version.cuda, devices=torch.cuda.device_count(), "
            "nccl=torch.distributed.is_nccl_available())))",
            engine.package,
            env=environment(args),
        )
    )
    if (
        packages.pop("devices") != 8
        or packages["version"] != engine.version
        or not packages["cuda"]
        or not packages["nccl"]
    ):
        raise ValueError(
            "isolated engine environment lacks eight visible GPUs, CUDA/NCCL or pinned package"
        )
    if args.profile == PD:
        nixl = query(
            sys.executable,
            "-I",
            "-B",
            "-c",
            "from nixl._api import nixl_agent; from importlib.metadata import version; "
            "print(version('nixl'))",
            env=environment(args),
        ).strip()
        if nixl != NIXL:
            raise ValueError(f"requires nixl=={NIXL} with UCX support")
        packages["nixl"] = nixl
    return dict(devices=devices, engine=engine.package, **packages)


def environment(args):
    env = {
        k: os.environ[k]
        for k in ("PATH", "HOME", "TMPDIR", "CUDA_HOME", "LD_LIBRARY_PATH", "VIRTUAL_ENV", "LANG")
        if k in os.environ
    }
    env.update(
        CUDA_DEVICE_ORDER="PCI_BUS_ID",
        CUDA_VISIBLE_DEVICES=DEVICES,
        PYTHONNOUSERSITE="1",
        PYTHONDONTWRITEBYTECODE="1",
        HF_HUB_OFFLINE="1",
        TRANSFORMERS_OFFLINE="1",
        HF_HUB_DISABLE_TELEMETRY="1",
        VLLM_NO_USAGE_STATS="1",
        DO_NOT_TRACK="1",
        VLLM_WORKER_MULTIPROC_METHOD="spawn",
        VLLM_HOST_IP=args.nodes[args.node_rank] if args.nodes else "127.0.0.1",
    )
    if args.out and not args.check_runtime:
        env.update(NCCL_DEBUG="INFO", NCCL_DEBUG_FILE=str(args.out / "nccl-%h-%p.log"))
    if args.nodes:
        env.update(NCCL_SOCKET_IFNAME=f"={args.nic}", GLOO_SOCKET_IFNAME=args.nic)
    if args.profile == PD:
        env.update(
            VLLM_NIXL_SIDE_CHANNEL_HOST=args.nodes[args.node_rank],
            VLLM_NIXL_SIDE_CHANNEL_PORT=str(args.master_port),
            VLLM_NIXL_ABORT_REQUEST_TIMEOUT="120",
            UCX_TLS="tcp",
            UCX_NET_DEVICES=args.nic,
        )
    if args.profile == "v4-flash-fp8":
        env["SGLANG_DSV4_FP4_EXPERTS"] = "0"
    return env


def command(args):
    api = [
        "--host",
        "127.0.0.1",
        "--port",
        str(args.port),
        "--served-model-name",
        args.served_name,
        "--load-format",
        "safetensors",
    ]
    python = [sys.executable, "-I", "-B", "-m"]
    if PROFILES[args.profile].package == "sglang":
        return python + [
            "sglang.launch_server",
            "--model-path",
            str(args.model),
            *api,
            "--tp",
            "8",
            "--context-length",
            "4096",
            "--max-running-requests",
            "8",
        ]
    argv = python + [
        "vllm.entrypoints.cli.main",
        "serve",
        str(args.model),
        *api,
        "--tensor-parallel-size",
        "8",
        "--distributed-executor-backend",
        "mp",
        "--max-model-len",
        "4096",
        "--max-num-seqs",
        "8",
        "--dtype",
        "bfloat16",
        "--disable-custom-all-reduce",
        "--no-enable-log-requests",
        "--disable-uvicorn-access-log",
    ]
    if args.profile == PD:
        config = dict(
            kv_connector="NixlConnector",
            engine_id=args.served_name,
            kv_role=("kv_producer", "kv_consumer")[args.node_rank],
            kv_connector_extra_config={"backends": ["UCX"]},
            kv_load_failure_policy="fail",
            kv_buffer_device="cpu",
        )
        argv += [
            "--enforce-eager",
            "--block-size",
            "16",
            "--kv-cache-memory-bytes",
            str(2 << 30),
            "--kv-transfer-config",
            json.dumps(config),
        ]
    elif args.nodes:
        argv += [
            "--pipeline-parallel-size",
            "2",
            "--nnodes",
            "2",
            "--node-rank",
            str(args.node_rank),
            "--master-addr",
            args.nodes[0],
            "--master-port",
            str(args.master_port),
        ]
        if args.node_rank == 1:
            argv.append("--headless")
    return argv
