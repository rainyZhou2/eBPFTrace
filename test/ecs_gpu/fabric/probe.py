#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Capture Linux endpoint inventory before or after an isolated fabric trial."""
import argparse
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import sys
import time

MOUNTS = {"3fs", "hf3fs", "fuse.3fs", "fuse.hf3fs"}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def token(value):
    require(isinstance(value, str) and re.fullmatch(r"[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,127}", value), "invalid identifier")
    return value


def check_hca(device):
    token(device["name"])
    require(not device["name"].lower().startswith(("rxe", "siw")) and device["driver"] not in ("rxe", "rdma_rxe", "siw")
            and re.fullmatch(r"[0-9a-f]{4}:[0-9a-f]{2}:[0-9a-f]{2}\.[0-7]", device["pci"])
            and device["link"] in ("Ethernet", "InfiniBand") and device["state"] == "4: ACTIVE"
            and type(device["port"]) is int and 1 <= device["port"] <= 255, "inactive or software RDMA device")
    token(device["driver"])
    if device["driver"] == "erdma" or device["name"].startswith("erdma_"):
        require(device["driver"] == "erdma" and re.fullmatch(r"erdma_[0-9]+", device["name"])
                and device["link"] == "Ethernet" and device["port"] == 1
                and device.get("counter_source") == "erdma_bytes", "unconfirmed eRDMA port")
    else:
        require(device.get("counter_source", "port_data") == "port_data", "unexpected port counter source")


def port_counters(endpoint, driver):
    # Never compare standard port data units with vendor byte counters across snapshots.
    if driver == "erdma":
        source = "erdma_bytes"
        files = ("hw_counters/hw_tx_bytes_cnt", "hw_counters/hw_rx_bytes_cnt")
    else:
        source = "port_data"
        files = ("counters/port_xmit_data", "counters/port_rcv_data")
    values = {}
    for key, filename in zip(("xmit", "rcv"), files):
        raw = (endpoint / filename).read_text().strip()
        require(re.fullmatch("[0-9]{1,20}", raw) and int(raw) < 1 << 64, "invalid RDMA port counter")
        values[key] = int(raw)
    return source, values


def rdma(name, port):
    require(type(port) is int and 1 <= port <= 255, "invalid port")
    ib = Path("/sys/class/infiniband") / token(name)
    pci = (ib / "device").resolve(strict=True)
    require((pci / "subsystem").resolve(strict=True) == Path("/sys/bus/pci"), "non-PCI RDMA device")
    nodes = [Path("/dev/infiniband") / path.name for path in Path("/sys/class/infiniband_verbs").glob("uverbs*")
             if (path / "ibdev").read_text().strip() == name]
    require(len(nodes) == 1 and stat.S_ISCHR(nodes[0].stat().st_mode)
            and os.access(nodes[0], os.R_OK | os.W_OK), "no accessible verbs node")
    endpoint = ib / "ports" / str(port)
    device = dict(name=name, port=port, pci=pci.name, driver=(pci / "driver").resolve(strict=True).name,
                  state=(endpoint / "state").read_text().strip(), link=(endpoint / "link_layer").read_text().strip())
    device["counter_source"], counters = port_counters(endpoint, device["driver"])
    check_hca(device)
    return device, counters


def output(*args):
    return subprocess.run(args, check=True, text=True, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                          timeout=5).stdout.strip()


def threefs(path):
    mount = path.resolve(strict=True)
    require(mount.is_dir(), "not a directory")
    fstype = output("findmnt", "-n", "-o", "FSTYPE", "--target", str(mount))
    require(fstype in MOUNTS, "3FS mount required")
    devices = output("nvidia-smi", "--query-gpu=uuid", "--format=csv,noheader").splitlines()
    uuids = [value.removeprefix("GPU-").replace("-", "").lower() for value in devices]
    require(uuids and all(re.fullmatch("[0-9a-f]{32}", value) for value in uuids), "GPU UUID unavailable")
    return dict(fstype=fstype, device=mount.stat().st_dev, gpus=sorted(uuids)), {}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--job", required=True)
    parser.add_argument("--host", required=True)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--hca")
    group.add_argument("--threefs", type=Path)
    parser.add_argument("--port", type=int, default=1)
    args = parser.parse_args()
    try:
        require(sys.platform == "linux", "Linux required")
        boot = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
        begin = time.time_ns()
        device, counters = rdma(args.hca, args.port) if args.hca is not None else threefs(args.threefs)
        result = dict(version=1, job=token(args.job), host=token(args.host), boot=token(boot),
                      mode="rdma" if args.hca is not None else "3fs", device=device, counters=counters,
                      begin_ns=begin, end_ns=time.time_ns(), status="PROBED")
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        message = str(error) if isinstance(error, ValueError) else "device or system utility unavailable"
        print(json.dumps(dict(status="UNAVAILABLE", reason=message)))
        return 77
    print(json.dumps(result, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
