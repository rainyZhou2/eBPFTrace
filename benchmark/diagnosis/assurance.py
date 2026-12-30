# SPDX-License-Identifier: Apache-2.0
"""Bounded inputs and immutable artifacts for independent measurements."""

from contextlib import contextmanager
import hashlib
import json
import math
import os
from pathlib import Path
import re
import stat
import tempfile


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def number(value, name, minimum=0, maximum=(1 << 63) - 1):
    require(type(value) is int and minimum <= value <= maximum, f"invalid {name}")
    return value


def scalar(value, name, minimum=0):
    require(type(value) in (float, int) and math.isfinite(value) and value >= minimum, f"invalid {name}")
    return value


def token(value, name):
    require(
        isinstance(value, str) and re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.:@/+\-]{0,254}", value),
        f"invalid {name}",
    )
    return value


def identity(item, *fields):
    return tuple(token(item[key], key) for key in fields)


def sha(value):
    require(isinstance(value, str) and re.fullmatch("[a-f0-9]{64}", value), "invalid SHA-256")
    return value


def unique(items):
    result = {}
    for name, value in items:
        require(isinstance(name, str) and name not in result, "invalid or duplicate field")
        result[name] = value
    return result


def parse(data):
    def decimal(value):
        result = float(value)
        require(math.isfinite(result), "nonfinite value")
        return result

    value = json.loads(data, object_pairs_hook=unique, parse_constant=decimal, parse_float=decimal)
    require(isinstance(value, dict), "expected an object")
    return value


@contextmanager
def opened(path, limit):
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(fd)
        require(stat.S_ISREG(info.st_mode) and info.st_size <= limit, "invalid file or size")
        yield stream


def read(path, size=8 << 20):
    with opened(path, size) as stream:
        data = stream.read(size + 1)
        require(len(data) <= size, "oversized file")
        return data


def config(path):
    data = read(path)
    if data.lstrip().startswith(b"{"):
        return parse(data)
    try:
        import yaml
    except ImportError as error:
        raise ValueError("YAML requires PyYAML, or supply JSON") from error

    class Loader(yaml.SafeLoader):
        def compose_node(self, parent, index):
            require(not self.check_event(yaml.AliasEvent), "YAML aliases unsupported")
            return super().compose_node(parent, index)

        def construct_mapping(self, node, deep=False):
            return unique(self.construct_pairs(node, deep))

    try:
        value = yaml.load(data, Loader=Loader)
    except yaml.YAMLError as error:
        raise ValueError("invalid YAML") from error
    require(isinstance(value, dict), "expected a mapping")
    return value


def rows(path, size=256 << 20, count=200000, row_limit=1 << 20, *, expected_digest=None):
    checksum = hashlib.sha256() if expected_digest is not None else None
    with opened(path, size) as stream:
        for index in range(count + 1):
            line = stream.readline(row_limit + 1)
            if not line:
                break
            size -= len(line)
            require(index < count and size >= 0 and len(line) <= row_limit, "input budget exceeded")
            if checksum is not None:
                checksum.update(line)
            yield parse(line)
        if checksum is not None:
            require(checksum.hexdigest() == sha(expected_digest), "record digest changed")


def encoded(value):
    return (json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n").encode()


def digest(data):
    return hashlib.sha256(data).hexdigest()


def file_digest(path, limit=4 << 30):
    value = hashlib.sha256()
    with opened(path, limit) as stream:
        while block := stream.read(1 << 20):
            limit -= len(block)
            require(limit >= 0, "file exceeds declared size")
            value.update(block)
    return value.hexdigest()


def publish(path, data):
    path = Path(path)
    with tempfile.NamedTemporaryFile(dir=path.parent) as stream:
        stream.write(data)
        stream.flush()
        os.fchmod(stream.fileno(), 0o400)
        os.fsync(stream.fileno())
        os.link(stream.name, path)
    fd = os.open(path.parent, os.O_DIRECTORY | os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
    return digest(data)


def save(path, value):
    return publish(path, encoded(value))


def cli(main):
    try:
        result = main()
        print(encoded(result).decode(), end="")
        return {"MISSING": 77, "FAIL": 1}.get(result.get("status"), 0)
    except (OSError, ValueError, TypeError, KeyError, OverflowError, RecursionError) as error:
        print(json.dumps({"status": "INVALID", "reason": str(error)}))
        return 2
