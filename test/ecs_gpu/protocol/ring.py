# SPDX-License-Identifier: Apache-2.0
"""Validate the directed physical rings independently of rank numbering."""

import re

from evidence import require

PREFIX = r"([A-Za-z0-9._-]{1,128}):(\d+):\d+ \[\d+\] NCCL INFO "


def receive_elements(count, nranks):
    # Each reduce-scatter and all-gather phase receives n-1 equal partitions.
    require(count % nranks == 0, "unaligned Ring input")
    return 2 * (nranks - 1) * (count // nranks)


def read_log(blob, first, network=None):
    log = blob.decode("utf-8")
    if network is None:
        require("Using network IB" not in log and "via NET/IB/" not in log, "unexpected Ring/Simple transport")
    init = re.findall(
        PREFIX + r"ncclCommInitRank\w* comm \S+ rank (\d+) nranks (\d+) "
        r"cudaDev (\d+) nvmlDev (\d+) busId [a-fA-F0-9]+ commId (0x[a-fA-F0-9]{1,16}) - Init COMPLETE",
        log,
    )
    require(len(init) == 1, "missing or ambiguous NCCL communicator initialization")
    host, pid, rank, world, device, physical, comm = init[0]
    n = first["nranks"]
    require(
        host == first["host"]
        and int(pid) == first["pid"]
        and int(rank) == first["rank"]
        and int(world) == n
        and int(device) == 0
        and int(physical) == int(rank) % (n // 2),
        "NCCL log identity mismatch",
    )
    links = {}
    for owner, process, label, prev, current, following in re.findall(
        PREFIX + r"Ring (\d+) : (\d+) -> (\d+) -> (\d+)", log
    ):
        channel, source, local, target = map(int, (label, prev, current, following))
        require(
            owner == host
            and process == pid
            and 0 <= channel < 64
            and channel not in links
            and local == first["rank"]
            and 0 <= source < n
            and 0 <= target < n
            and local not in (source, target),
            "invalid NCCL ring edge",
        )
        links[channel] = (source, target)
    require(len(links) == first["channels"], "missing NCCL ring edges")
    return comm, links, transports(log, first, links, network)


def transports(log, first, links, network=None):
    # NCCL may provision tree connectors too. Only follow the directed ring
    # and connector 0 used by the instrumented Simple receiver.
    local, width = first["rank"], first["nranks"] // 2
    expected = {}
    for channel, (prev, following) in links.items():
        expected[channel, local, following] = "send" if local // width != following // width else ""
        if prev // width != local // width:
            expected[channel, prev, local] = "receive"
    pattern = (
        PREFIX + r"Channel (\d+)(?:/0)? : (\d+)\[(\d+)\] -> (\d+)\[(\d+)\] "
        r"(?:\[(send|receive)\] )?via (\S+)"
    )
    modes = {}
    for host, pid, label, source, src_device, target, dst_device, side, mode in re.findall(pattern, log):
        key = channel, sender, receiver = int(label), int(source), int(target)
        if key not in expected:
            continue
        require(
            host == first["host"]
            and int(pid) == first["pid"]
            and side == expected[key]
            and int(src_device) == sender % width
            and int(dst_device) == receiver % width
            and key not in modes,
            "invalid or duplicate ring connector",
        )
        if side and network is not None:
            network.bind(key, side, mode)
        else:
            require(
                mode == "NET/Socket/0" if side else mode in ("P2P/CUMEM", "SHM/direct/direct"),
                "unexpected Ring/Simple transport",
            )
        modes[key] = mode
    require(modes.keys() == expected.keys(), "missing ring connector")
    return {str(c): modes[c, local, following] for c, (_, following) in links.items()}


def incoming(links, outbound):
    return [{str(c): outbound[prev][str(c)] for c, (prev, _) in neighbors.items()} for neighbors in links]


def cycles(links):
    world = len(links)
    channels = sorted(links[0])
    require(
        len(channels) == 2 and all(sorted(row) == channels for row in links), "inconsistent physical channels"
    )
    rings = {}
    for channel in channels:
        path, visited = [], set()
        rank = 0
        for _ in range(world):
            require(rank not in visited, "disconnected NCCL subrings")
            path.append(rank)
            visited.add(rank)
            following = links[rank][channel][1]
            require(links[following][channel][0] == rank, "inconsistent NCCL ring predecessor")
            rank = following
        require(rank == 0, "unclosed NCCL ring")
        rings[str(channel)] = path
    return rings


def check_observations(links, rows, sdk):
    predecessors = {str(c): edge[0] for c, edge in links.items()}
    successors = {str(c): edge[1] for c, edge in links.items()}
    mask = f"{sum(1 << c for c in links):016x}"
    for row in rows:
        if "wait" in row:
            require(
                row["wait"]["predecessors"] == predecessors and row["wait"]["mask"] == mask,
                "journal and NCCL log disagree on active receive neighbors",
            )
            if row["wait"]["version"] == 2:
                require(
                    row["wait"]["successors"] == successors,
                    "journal and NCCL log disagree on active send neighbors",
                )
    if sdk["status"] == "MASKS_MATCHED":
        require(
            all(e["mask"] == mask for e in sdk["completions"].values()),
            "SDK and NCCL log disagree on active channels",
        )


def distances(rings, late, target):
    return {channel: (path.index(target) - path.index(late)) % len(path) for channel, path in rings.items()}


def check_flow(waits, count):
    require(len({s["version"] for s in waits}) == 1, "mixed journal versions")
    expected = 2 * (len(waits) - 1) * count
    require(sum(s["received_elements"] for s in waits) == expected, "incomplete global receive volume")
    if waits[0]["version"] == 1:
        return
    require(sum(s["sent_elements"] for s in waits) == expected, "incomplete global send volume")
    for sender in waits:
        for channel, target in sender["successors"].items():
            receiver = waits[target]
            require(
                sender["steps"]["send"][channel] == receiver["steps"]["receive"][channel]
                and sender["channel_sent_elements"][channel]
                == receiver["channel_received_elements"][channel],
                "ring send and receive steps or volumes disagree",
            )
