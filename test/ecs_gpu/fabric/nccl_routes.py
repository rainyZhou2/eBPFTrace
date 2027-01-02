#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Reconcile per-rank IB routes with unmerged HCAs on two isolated Torch hosts."""

import argparse
from collections import Counter, defaultdict
import json
from pathlib import Path
import re
import sys
import tarfile

if __package__:
    from .review import Inputs, integer, intervals, one, parse, require, token
else:
    from review import Inputs, integer, intervals, one, parse, require, token

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from evidence import archive

PREFIX = re.compile(r"([A-Za-z0-9_.-]{1,128}):([0-9]+):[0-9]+ \[[0-9]+\] NCCL INFO (.*)")
INIT = re.compile(
    r"ncclCommInitRank\w* comm (0x[0-9a-fA-F]+) rank (\d+) nranks (\d+) cudaDev (\d+) nvmlDev (\d+) "
    r"busId ([0-9a-fA-F]+) commId (0x[0-9a-fA-F]{1,16}) - Init COMPLETE"
)
PATH = re.compile(
    r"Channel (\d+)(?:/(\d+))? : (\d+)\[(\d+)\] -> (\d+)\[(\d+)\] "
    r"\[(send|receive)\] via NET/IB/(\d+)(?:/GDRDMA)?"
)
QP = re.compile(r"NET/IB: NCCL Dev (\d+) IbDev (\d+) Port (\d+) qpn (\d+) .*")
PCI = re.compile(
    r"NET/IB: \[(\d+)\] ([\w.-]+):uverbs\d+:(\d+)/(?:RoCE|IB) .*?pciPath=\S+/([0-9a-f:.]+)(?: .*|$)"
)


def adapters(messages, expected):
    summary = one(s.split("Using ", 1)[1] for s in messages if re.match(r"NET/IB *: Using ", s))
    entries = re.findall(r"\[(\d+)\]([a-zA-Z0-9_.-]+:\d+)/(?:RoCE|IB)\b", summary)
    mapping = {int(k): v for k, v in entries}
    require(len(entries) == len(mapping) == len(expected) and set(mapping.values()) == expected,
            "missing, merged or unexpected IB port")
    slots = {}
    for s in messages:
        info = PCI.fullmatch(s)
        if info:
            port = f"{info[2]}:{info[3]}"
            require(port == mapping.get(int(info[1])) and port not in slots, "ambiguous IB PCI inventory")
            slots[port] = info[4]
        if "Made virtual device" in s:
            info = re.fullmatch(r"NET/IB *: Made virtual device \[(\d+)\] name=(\S+) speed=\d+ ndevs=1", s)
            require(info and mapping.get(int(info[1]), "").split(":")[0] == info[2], "ambiguous IB virtual device")
    require(set(slots) == expected and len(set(slots.values())) == len(expected), "incomplete IB PCI inventory")
    return mapping, slots


def connectors(messages, rank, width, ports):
    links = {}
    qps = set()
    for s in messages:
        if s.startswith("NET/IB: NCCL Dev "):
            qp = QP.fullmatch(s)
            require(qp, "unrecognized IB queue pair")
            dev, ib, port, number = map(int, qp.groups())
            require(dev == ib and dev in ports and ports[dev].endswith(f":{port}")
                    and 0 < number < 1 << 32 and (dev, number) not in qps, "ambiguous queue pair")
            qps.add((dev, number))
        if "via NET/" not in s:
            continue
        path = PATH.fullmatch(s)
        require(path, "socket fallback or unsupported network connector")
        channel, index, source, src_gpu, target, dst_gpu, side, dev = path.groups()
        a, b = int(source), int(target)
        key = int(channel), int(index or 0), a, b
        require(a < 2 * width and b < 2 * width and a // width != b // width
                and (int(src_gpu), int(dst_gpu)) == (a % width, b % width)
                and rank == (a if side == "send" else b) and key not in links
                and int(dev) in ports, "invalid or repeated IB connector")
        links[key] = side, ports[int(dev)]
    sent = Counter(port for side, port in links.values() if side == "send")
    provisioned = Counter(ports[dev] for dev, _ in qps)
    require(sent == provisioned, "expected exactly one local QP per sending connector on each port")
    return links, {(ports[dev], number) for dev, number in qps}


def rank_log(data, pid, rank, width, expected, *, single_visible_gpu=False):
    require(0 < len(data) <= 4 << 20, "NCCL log size")
    hosts = set()
    messages = []
    for line in data.decode().splitlines():
        require(len(line) <= 16384 and "NCCL WARN" not in line and "Abort COMPLETE" not in line,
                "NCCL log warning or abort")
        entry = PREFIX.fullmatch(line)
        if not entry:
            require(not any(marker in line for marker in ("Using network", "via NET/", "Init COMPLETE",
                    "Destroy COMPLETE", "NET/IB")), "unrecognized NCCL evidence")
            continue
        require(int(entry[2]) == pid, "foreign PID")
        hosts.add(entry[1])
        messages.append(entry[3])
    host = one(iter(hosts))
    require(one(s for s in messages if s.startswith("Using network ")) == "Using network IB",
            "missing IB selection or socket fallback")
    start = INIT.fullmatch(one(s for s in messages if s.endswith(" - Init COMPLETE")))
    cuda = 0 if single_visible_gpu else rank % width
    require(start and tuple(map(int, start.groups()[1:5])) == (rank, width * 2, cuda, rank % width),
            "rank or GPU mismatch")
    end = one(s for s in messages if s.endswith(" - Destroy COMPLETE"))
    require(end == f"comm {start[1]} rank {rank} nranks {width*2} cudaDev {cuda} busId {start[6]} - Destroy COMPLETE"
            and messages.index(start[0]) < messages.index(end), "communicator lifetime mismatch")
    require(not any("via NET/" in line or line.startswith(("NET/IB: NCCL Dev ", "Using network "))
                    for line in messages[messages.index(end) + 1:]), "route after communicator destruction")
    ports, slots = adapters(messages, expected)
    links, qps = connectors(messages, rank, width, ports)
    return host, start[7], int(start[6], 16), links, qps, slots


def owner(data, rank):
    require(0 < len(data) <= 32 << 20, "workload journal size")
    owners = set()
    first = last = 0
    for line in data.splitlines():
        require(len(line) <= 2 << 20, "excessive workload row")
        row = parse(line)
        require(integer(row["rank"], 0) == rank, "unexpected workload rank")
        begin, end = integer(row["begin"]), integer(row["end"])
        require(last <= begin < end, "invalid workload interval")
        first, last = first or begin, end
        gpu = row["uuid"].removeprefix("GPU-").replace("-", "").lower()
        require(re.fullmatch("[0-9a-f]{32}", gpu), "invalid GPU UUID")
        owners.add((integer(row["pid"]), gpu))
    return *one(iter(owners)), first, last


def archive_pairs(files, host, expected):
    paths = {name for name in files if name.startswith("counters/") and name.endswith(("-before.json", "-after.json"))}
    if not paths:
        return []
    require(len(paths) == 2 * len(expected), "incomplete archived probes")
    pairs = []
    for port in sorted(expected):
        hca = port.split(":")[0]
        pair = []
        for phase in ("before", "after"):
            key = f"counters/{hca}-{phase}.json"
            require(key in paths and 0 < len(files[key]) <= 16384, "missing or oversized archived probe")
            probe = parse(files[key])
            device = probe["device"]
            require(probe["host"] == host and f"{device['name']}:{device['port']}" == port,
                    "archived probe endpoint mismatch")
            pair.append(probe)
        pairs.append(tuple(pair))
    return pairs


def snapshots(job, expected, probes):
    require(len(probes) == 2 * len(expected), "one probe pair required per host and port")
    grouped = defaultdict(list)
    for before, after in probes:
        device = before["device"]
        grouped[f"{device['name']}:{device['port']}"].append((before, after))
    require(set(grouped) == expected, "unexpected hardware probe")
    return {port: intervals(job, "rdma", pairs) for port, pairs in grouped.items()}


def counters(pair, first, last, slot):
    before, after = pair
    device = before["device"]
    require(device["pci"] == slot, "NCCL and probe PCI mismatch")
    require(integer(before["end_ns"]) <= first and last <= integer(after["begin_ns"]),
            "probe does not bracket measured workload")
    delta = {k: integer(after["counters"][k], 0) - integer(before["counters"][k], 0) for k in ("xmit", "rcv")}
    require(min(delta.values()) > 0, "port idle, reset or wrapped")
    return dict(counter_source=device["counter_source"], raw_counter_delta=delta)


def audit(root, job, hcas, width=8, probes=()):
    def read_node(node):
        for suffix, limit in (("tgz", 256 << 20), ("sha256", 8 << 20)):
            path = root / f"{job}-{node}.{suffix}"
            require(not path.is_symlink() and path.is_file() and path.stat().st_size <= limit,
                    "invalid archive or manifest")
        return archive(root, job, node)

    return audit_nodes(job, hcas, read_node, width=width, probes=probes)


def audit_nodes(job, hcas, read_node, *, width=8, probes=(), single_visible_gpu=False):
    require(re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}", job), "invalid job")
    require(type(width) is int and width in (1, 2, 4, 8), "unsupported width")
    expected = set(hcas)
    require(len(hcas) == len(expected) and 0 < len(expected) <= 8, "invalid HCA count")
    for port in expected:
        name, value = port.split(":")
        require(not token(name).lower().startswith(("rxe", "siw")) and integer(value) <= 255, "invalid HCA")
    inventory = {}
    if probes:
        require(len(probes) == 2 * len(expected), "one probe pair required per host and port")
        inputs = Inputs()
        external = [tuple(parse(inputs.read(p, 16384)) for p in pair) for pair in probes]
        inventory = snapshots(job, expected, external)
    embedded = []
    comms, devices, hosts = set(), set(), {}
    routes = {"send": {}, "receive": {}}
    totals = []
    for node in range(2):
        files = read_node(node)
        pids, pci, names, qps = set(), set(), set(), set()
        counts = Counter()
        slots = {}
        first, last = 1 << 64, 0
        for rank in range(node * width, (node + 1) * width):
            pid, gpu, begin, end = owner(files.get(f"{rank}/windows.jsonl", b""), rank)
            first, last = min(first, begin), max(last, end)
            host, comm, bus, links, pairs, current = rank_log(
                files.get(f"{pid}.nccl.log", b""), pid, rank, width, expected,
                single_visible_gpu=single_visible_gpu)
            if single_visible_gpu:
                require(all(parse(line)["host"] == host for line in files[f"{rank}/windows.jsonl"].splitlines()),
                        "rank log host mismatch")
            require(not slots or current == slots, "inconsistent PCI mapping across ranks")
            slots = current
            require(pid not in pids and bus not in pci and gpu not in devices and qps.isdisjoint(pairs),
                    "duplicate process, GPU or QP")
            names.add(host)
            pids.add(pid)
            pci.add(bus)
            devices.add(gpu)
            comms.add(comm)
            qps.update(pairs)
            for key, (side, port) in links.items():
                require(key not in routes[side], "ambiguous route")
                routes[side][key] = port
                counts[port, side] += 1
        require({n for n in files if n.endswith(".nccl.log")} == {f"{p}.nccl.log" for p in pids},
                "unexpected NCCL process")
        host = one(iter(names))
        hosts[host] = first, last
        embedded.extend(archive_pairs(files, host, expected))
        for port in sorted(expected):
            tx, rx = counts[port, "send"], counts[port, "receive"]
            require(tx and rx, "one or more requested ports lack bidirectional routes")
            totals.append(dict(host=host, port=port, send=tx, receive=rx,
                               send_qps=sum(device == port for device, _ in qps), pci=slots[port]))
    require(len(hosts) == 2 and len(comms) == 1 and routes["send"].keys() == routes["receive"].keys(),
            "unpaired IB route, duplicate host or mixed communicator")
    if embedded:
        captured = snapshots(job, expected, embedded)
        require(not inventory or inventory == captured, "external records disagree with archived probes")
        inventory = captured
    if inventory:
        for host in hosts:
            require(all(host in endpoints for endpoints in inventory.values()), "NCCL and probe host mismatch")
            require(len({endpoints[host][0]["boot"] for endpoints in inventory.values()}) == 1, "host restarted")
        for item in totals:
            host = item["host"]
            item.update(counters(inventory[item["port"]][host], *hosts[host], item["pci"]))
    links = [dict(channel=c, connector=i, sender=a, receiver=b, send_port=port, receive_port=routes["receive"][key])
             for key, port in sorted(routes["send"].items()) for c, i, a, b in (key,)]
    return dict(schema="etrace.nccl-routes/v1", status="NCCL_IB_ROUTES_VERIFIED", job=job, ranks=len(devices),
                comm_id=comms.pop(), connections=len(links), ports=totals, links=links, hardware_accepted=False,
                transferred_bytes=None, gpudirect_verified=False, port_activity_correlated=bool(inventory))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--job", required=True)
    parser.add_argument("--hca", action="append", required=True)
    parser.add_argument("--width", type=int, default=8)
    parser.add_argument("--probe", type=Path, nargs=2, action="append", metavar=("BEFORE", "AFTER"))
    args = parser.parse_args()
    try:
        report = audit(args.directory, args.job, args.hca, args.width, args.probe)
    except (KeyError, ValueError, IndexError, TypeError, AttributeError, OSError, tarfile.TarError, EOFError,
            RecursionError) as exc:
        print(json.dumps(dict(status="UNVERIFIED", hardware_accepted=False,
                              reason=str(exc) if type(exc) is ValueError else "invalid or missing route evidence")))
        return 1
    print(json.dumps(report, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
