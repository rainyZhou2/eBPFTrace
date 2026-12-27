# SPDX-License-Identifier: Apache-2.0
"""Read the local Agent contract once at adapter initialization."""

import json
import os
import stat


def read_document(path, limit):
    if not os.path.isabs(path):
        raise ValueError("expected absolute SDK configuration path")
    fd = os.open(path, os.O_RDONLY | os.O_CLOEXEC | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(fd)
        if (not stat.S_ISREG(info.st_mode) or info.st_uid not in (0, os.geteuid())
                or info.st_mode & 0o022 or not 0 < info.st_size <= limit):
            raise ValueError("unsafe or oversized SDK configuration")
        raw = stream.read(limit + 1)
    if len(raw) != info.st_size:
        raise ValueError("SDK configuration changed")
    doc = json.loads(raw)
    if not isinstance(doc, dict):
        raise ValueError("expected SDK configuration object")
    return doc


def supports(tag: int, socket_path=None) -> bool:
    path = os.environ.get("ETRACE_CAPABILITIES_FILE")
    if tag == 32:
        path = os.environ.get("ETRACE_COVERAGE_CAPABILITIES_FILE", path)
    if path is None:
        path = (socket_path or os.environ.get("ETRACE_FACT_SOCKET", "")) + ".capabilities"
    try:
        doc = read_document(path, 65536)
        tags = doc.get("payload_tags")
        return (type(tag) is int and type(doc.get("contract_revision")) is int and doc["contract_revision"] == 1
                and isinstance(tags, list) and len(tags) <= 64 and all(type(t) is int for t in tags)
                and tag in tags)
    except (OSError, ValueError, RecursionError):
        return False
