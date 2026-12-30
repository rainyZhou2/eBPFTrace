# SPDX-License-Identifier: Apache-2.0
"""Bounded read-only retrieval from scheduler-approved rank tasks."""

import hashlib
import os
import random
import socket
import stat
import struct
import tempfile
import time

from scheduler import connection, request_for, slot
from scheduler_tls import timeout
from assurance import encoded, number, opened, require, sha

PROTOCOL = "etrace.bundle-chunk/v1"
CHUNK = 1 << 20
MAX_TOTAL = 4 << 30
ATTEMPTS = 3
HEADER = struct.Struct("!8s32s32sI")
MAGIC = b"ETRCBL01"


def chunk_request(plan, target, duration, plan_digest, inventory_digest, bundle, offset):
    size = number(bundle["size_bytes"], "bundle size", 1, plan["max_capture_bytes"])
    number(offset, "chunk offset", 0, size - 1)
    require(offset % CHUNK == 0, "misaligned chunk")
    return request_for(
        plan,
        target,
        duration,
        "Fetch",
        plan_digest,
        protocol=PROTOCOL,
        inventory_digest=sha(inventory_digest),
        bundle_digest=sha(bundle["bundle_digest"]),
        size_bytes=size,
        offset=offset,
        length=min(CHUNK, size - offset),
    )


def file_identity(info):
    require(
        stat.S_ISREG(info.st_mode)
        and info.st_nlink == 1
        and info.st_uid == os.geteuid()
        and not info.st_mode & 0o077,
        "unsafe bundle",
    )
    return info.st_dev, info.st_ino, info.st_ctime_ns, info.st_size


def send_chunk(client, request, path, expected_identity, deadline):
    with opened(path, request["size_bytes"]) as stream:
        fd = stream.fileno()
        require(file_identity(os.fstat(fd)) == expected_identity, "bundle replaced")
        chunk = os.pread(fd, request["length"], request["offset"])
        require(
            file_identity(os.fstat(fd)) == expected_identity and len(chunk) == request["length"],
            "bundle changed",
        )
    header = HEADER.pack(
        MAGIC, bytes.fromhex(request["request_id"]), hashlib.sha256(chunk).digest(), len(chunk)
    )
    client.settimeout(timeout(deadline))
    client.sendall(header + chunk)


def read_exact(client, size, deadline):
    data = bytearray(size)
    view = memoryview(data)
    while view:
        client.settimeout(timeout(deadline))
        received = client.recv_into(view)
        if not received:
            raise ConnectionError("truncated bundle chunk")
        view = view[received:]
    return data


def receive_chunk(root, allocation, request, deadline):
    with connection(root, allocation, deadline) as client:
        client.settimeout(timeout(deadline))
        client.sendall(encoded(request))
        magic, request_id, checksum, length = HEADER.unpack(read_exact(client, HEADER.size, deadline))
        require(
            magic == MAGIC and request_id.hex() == request["request_id"] and length == request["length"],
            "unexpected bundle frame",
        )
        chunk = read_exact(client, length, deadline)
        if hashlib.sha256(chunk).digest() != checksum:
            raise ConnectionError("corrupt bundle chunk")
        return chunk


def check_active(deadline, cancelled):
    timeout(deadline)
    if cancelled.is_set():
        raise InterruptedError("download cancelled")


def retrieve_chunk(root, allocation, request, deadline, cancelled):
    for attempt in range(ATTEMPTS):
        check_active(deadline, cancelled)
        try:
            return receive_chunk(root, allocation, request, min(deadline, time.monotonic() + 5)), attempt
        except (TimeoutError, ConnectionError, socket.timeout):
            if attempt + 1 == ATTEMPTS:
                raise
            cancelled.wait(min(timeout(deadline), random.uniform(0.02, 0.05) * 2**attempt))


def retrieve(
    root, directory, plan, target, duration, plan_digest, inventory_digest, bundle, deadline, cancelled
):
    check_active(deadline, cancelled)
    allocation = slot(plan, target)
    rank = number(target["rank"], "rank", 0, len(plan["nodes"]) - 1)
    filename = f"rank-{rank}.etrace"
    size = number(bundle["size_bytes"], "bundle size", 1, plan["max_capture_bytes"])
    retries = 0
    with tempfile.NamedTemporaryFile(dir=directory) as stream:
        for offset in range(0, size, CHUNK):
            request = chunk_request(plan, target, duration, plan_digest, inventory_digest, bundle, offset)
            chunk, retried = retrieve_chunk(root, allocation, request, deadline, cancelled)
            retries += retried
            stream.write(chunk)
        stream.flush()
        os.fchmod(stream.fileno(), 0o400)
        os.fsync(stream.fileno())
        identity = file_identity(os.fstat(stream.fileno()))
        require(identity[-1] == size, "unexpected transfer size")
        checksum = hashlib.sha256()
        stream.seek(0)
        for _ in range(0, size, CHUNK):
            check_active(deadline, cancelled)
            checksum.update(stream.read(CHUNK))
        require(
            checksum.hexdigest() == bundle["bundle_digest"]
            and file_identity(os.lstat(stream.name)) == identity,
            "unsealed bundle",
        )
        check_active(deadline, cancelled)
        os.link(stream.name, directory / filename, follow_symlinks=False)
    fd = os.open(directory, os.O_DIRECTORY | os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
    return dict(rank=rank, file=filename, retries=retries, **bundle)
