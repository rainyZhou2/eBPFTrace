# SPDX-License-Identifier: Apache-2.0
"""Bind a single-host DDP launch to one completed NCCL communicator."""

import re

from assurance import digest, read, require

_PREFIX = rb"([^: \n]{1,255}):(\d{1,10}):\d{1,10} \[(\d{1,4})\] NCCL INFO "
_OWNER = rb"comm (0x[\da-fA-F]{1,16}) rank (\d{1,4}) nranks (\d{1,4}) cudaDev (\d{1,4}) "
_START = re.compile(
    _PREFIX + rb"ncclCommInitRank\w* " + _OWNER +
    rb"nvmlDev (\d{1,4}) busId ([\da-fA-F]{1,16}) commId (0x[\da-fA-F]{1,16}) - Init COMPLETE"
)
_END = re.compile(_PREFIX + _OWNER + rb"busId ([\da-fA-F]{1,16}) - Destroy COMPLETE")


def lifecycle(data, pid, rank, world):
    markers = [line for line in data.splitlines() if line.endswith((b"Init COMPLETE", b"Destroy COMPLETE"))]
    require(len(markers) == 2 and b" - Abort " not in data, "missing or aborted NCCL initialization")
    start, end = _START.fullmatch(markers[0]), _END.fullmatch(markers[1])
    require(
        start and end and start.groups()[:7] == end.groups()[:7] and start[9] == end[8]
        and tuple(int(start[i]) for i in (2, 3, 5, 6, 7)) == (pid, rank, rank, world, rank),
        "NCCL initialization or shutdown mismatched",
    )
    return start[1], int(start[10], 16), int(start[8]), int(start[9], 16)


def communicator(directory, row):
    world = len(row["ranks"])
    logs, devices, links = [], [], set()
    for i, pid in enumerate(row["worker_pids"]):
        data = read(directory / f"nccl-{i}.log", 8 << 20)
        logs.append(digest(data))
        host, comm, nvml, pci = lifecycle(data, pid, i, world)
        links.add((host, comm))
        devices.append((nvml, pci))
    require(logs == row["nccl_logs"] and len(links) == 1, "NCCL logs, host or communicator changed")
    require(all(len(set(column)) == world for column in zip(*devices, strict=True)), "NCCL device collision")
    host, comm = links.pop()
    return comm, (host, tuple(devices))
