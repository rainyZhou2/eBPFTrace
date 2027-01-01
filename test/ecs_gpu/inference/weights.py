# SPDX-License-Identifier: Apache-2.0
"""Read-only verification of revision-pinned, immutable local safetensors snapshots."""

from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import os
from pathlib import Path
import re


CATALOG = json.loads(Path(__file__).with_name("snapshots.json").read_bytes())
SHARDS = json.loads(Path(__file__).with_name("shards.json").read_bytes())
INDEX = "model.safetensors.index.json"


def metadata(path, limit=1 << 20):
    if not path.is_file() or not 0 < path.stat().st_size <= limit:
        raise ValueError(f"missing or oversized {path.name}")
    with path.open("rb") as stream:
        data = stream.read(limit + 1)
    if len(data) > limit:
        raise ValueError(f"oversized {path.name}")
    return data, hashlib.sha256(data).hexdigest()


def shard_digest(path):
    sha = hashlib.sha256()
    with path.open("rb") as stream:
        while data := stream.read(4 << 20):
            sha.update(data)
    return sha.hexdigest()


def inspect_shards(path, index, expected, *, file_bytes=None):
    names = set(index["weight_map"].values())
    if (
        not names
        or names != expected.keys()
        or any(p.name not in names for p in path.glob("*.safetensors"))
        or any(not (path / n).is_file() for n in names)
    ):
        raise ValueError("missing or unexpected safetensors shards")
    size = total = 0
    ordered = sorted(names)
    for name in ordered:
        shard = path / name
        if not re.fullmatch(r"model(?:-\d+-of-\d+|_mtp)\.safetensors", name):
            raise ValueError("invalid safetensors shard")
        with shard.open("rb") as stream:
            header = int.from_bytes(stream.read(8), "little")
            length = os.fstat(stream.fileno()).st_size
            payload = length - header - 8
            if not 0 < header <= 1 << 20 or payload <= 0:
                raise ValueError(f"invalid safetensors header in {name}")
            size += payload
            total += length

    # Repacked FP8 and W4A16 indices retain stale pre-conversion totals. Their
    # pinned Git LFS sizes include headers. File hashes remain mandatory in both modes.
    if file_bytes is None:
        if size != index["metadata"]["total_size"]:
            raise ValueError("safetensors payload size disagrees with index")
    elif total != file_bytes:
        raise ValueError("safetensors file size disagrees with pinned LFS objects")
    with ThreadPoolExecutor(max_workers=4) as workers:
        hashes = dict(zip(ordered, workers.map(shard_digest, (path / n for n in ordered))))
    for name, sha in hashes.items():
        if sha != expected[name]:
            raise ValueError(f"SHA256 mismatch for {name}")
    return dict(shards=len(ordered), shard_sha256=hashes, tensor_bytes=size)


def inspect_service(path, profile):
    pin = CATALOG[profile]
    expected = SHARDS[pin["revision"]]
    allowed = expected.keys() | pin["sha256"].keys()
    required = {
        "config.json",
        INDEX,
        "tokenizer.json",
        "tokenizer_config.json",
        "generation_config.json",
    }
    if pin["sha256"].keys() != required:
        raise ValueError("incomplete service metadata manifest")
    for entry in path.iterdir():
        if entry.name not in allowed or entry.is_symlink() or not entry.is_file():
            raise ValueError("unexpected file or link in service snapshot")
    for name, digest in pin["sha256"].items():
        raw, actual = metadata(path / name, limit=16 << 20)
        if digest != actual:
            raise ValueError(f"SHA256 mismatch for {name}")
        if name == INDEX:
            index = json.loads(raw)
    verified = inspect_shards(path, index, expected, file_bytes=pin["shard_bytes"])
    return dict(**pin, **verified, index_tensor_bytes=index["metadata"]["total_size"])
