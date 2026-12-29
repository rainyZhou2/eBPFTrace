# SPDX-License-Identifier: Apache-2.0
import errno
import os
import random
import socket
import time

from _records import canonical, digest, require
from etrace_capabilities import read_document


def submit(path, batch):
    require(os.path.isabs(path), "absolute Agent socket required")
    contract = read_document(path + ".capabilities", 65536)
    tags = contract["payload_tags"]
    require(type(contract["contract_revision"]) is int and contract["contract_revision"] == 1
            and isinstance(tags, list) and len(tags) <= 64 and all(type(t) is int for t in tags)
            and 34 in tags, "pinned storage source unavailable")
    events = batch["events"]
    require(isinstance(events, list) and 1 <= len(events) <= 1024 and digest(events) == batch["batch_id"],
            "invalid storage batch")
    payloads = []
    total = 0
    for event in events:
        fields = [tag for field, tag in (("storage_io", 34), ("workload_phase", 35), ("topology_binding", 38))
                  if field in event]
        require(len(fields) == 1 and fields[0] in tags, "unsupported Agent payload")
        data = canonical(event).encode()
        total += len(data)
        require(len(data) < 65536 and total <= 8 << 20, "Agent batch too large")
        payloads.append(data)
    deadline = time.monotonic() + 5
    with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as stream:
        if stream.getsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF) < max(map(len, payloads)):
            stream.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 128 << 10)
        stream.settimeout(5)
        stream.connect(path)
        for payload in payloads:
            for attempt in range(6):
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("storage submission deadline")
                stream.settimeout(remaining)
                try:
                    if stream.send(payload) != len(payload):
                        raise OSError("short Agent submission")
                    break
                except OSError as error:
                    if attempt == 5 or error.errno not in (errno.EAGAIN, errno.EWOULDBLOCK, errno.ENOBUFS):
                        raise
                    time.sleep(min(remaining, random.uniform(.001, .002) * 2**attempt))
    return dict(batch_id=batch["batch_id"], submitted=len(payloads))
