#!/usr/bin/env python3
"""Bounded archive parser regressions including attacks with recomputed hashes."""

import argparse
from hashlib import sha256
from pathlib import Path
import random
import struct
import subprocess
import tempfile


FRAME = struct.Struct("<HHIQQQ32s")
FOOTER = struct.Struct("<8sQQQ32s32s")


def digest(data):
    return sha256(data).digest()


def repair_index(data):
    magic, offset, length, total, _, _ = FOOTER.unpack_from(data, len(data) - FOOTER.size)
    data[offset + 32:offset + FRAME.size] = digest(data[offset + FRAME.size:total - FOOTER.size])
    index = digest(data[offset:offset + length])
    prefix = digest(data[:-FOOTER.size])
    FOOTER.pack_into(data, total - FOOTER.size, magic, offset, length, total, index, prefix)
    return data


def replace_frame(original, ordinal, update):
    data = bytearray(original)
    offset = FOOTER.unpack_from(data, len(data) - FOOTER.size)[1]
    pos = 32
    while pos < offset:
        _, _, _, number, length, _, old_hash = FRAME.unpack_from(data, pos)
        start = pos + FRAME.size
        if number == ordinal:
            changed = update(data[start:start + length])
            if len(changed) != length or changed == data[start:start + length]:
                raise ValueError("mutation must change bytes and preserve length")
            data[start:start + length] = changed
            new_hash = digest(changed)
            data[pos + 32:start] = new_hash
            idx = data.index(old_hash, offset + FRAME.size, len(data) - FOOTER.size)
            data[idx:idx + 32] = new_hash
            return repair_index(data)
        pos = start + length
    raise ValueError("required frame absent from golden archive")


def mutations(data, count, seed):
    for pos in (0, 8, 9, 12, 31, 32, 34, 36, 40, 48, 56, 64, 96, -96, -88, -80, -72, -64, -32, -1):
        changed = bytearray(data)
        changed[pos] ^= 0x80
        yield f"bit flip {pos}", changed
    for pos in (32, 34, 36, 40, 48, 56):
        changed = bytearray(data)
        changed[pos:pos + 8] = bytes([255]) * 8
        yield f"forged header {pos}", repair_index(changed)
    for n in (0, 31, 32, 64, 95, 96, len(data) - 97, len(data) - 1):
        yield f"cut {n}", data[:n]
    yield "tail", data + bytes(1)
    yield "oversize nested message", replace_frame(data, 1, lambda b: b"\x12\xff\xff\xff\xff\x7f" + b[6:])
    yield "invalid group", replace_frame(data, 1, lambda b: b"\x0b" * len(b))
    yield "different job", replace_frame(data, 2, lambda b: b.replace(b"train-42.1", b"train-43.1"))
    rng = random.Random(seed)
    for i in range(count):
        mutated = bytearray(data)
        mutated[rng.randrange(len(data))] ^= rng.randint(1, 255)
        yield f"random {i}", mutated


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("etrace", type=Path)
    parser.add_argument("golden", type=Path)
    parser.add_argument("--count", type=int, default=32)
    parser.add_argument("--seed", type=int, default=20261230)
    args = parser.parse_args()
    if not 0 <= args.count <= 100000:
        parser.error("--count outside 0..100000")
    with tempfile.TemporaryDirectory(prefix="archive-regression-") as tmp:
        path = Path(tmp) / "input.etrace"

        def verify(raw):
            path.write_bytes(raw)
            return subprocess.run(
                [str(args.etrace.resolve()), "inspect", "--input", str(path), "--verify"],
                capture_output=True, timeout=10, check=False
            )

        data = args.golden.read_bytes()
        valid = verify(data)
        if valid.returncode:
            raise RuntimeError(f"valid fixture rejected: {valid.stderr[:512]!r}")
        total = 0
        for label, mutated in mutations(data, args.count, args.seed):
            rejected = verify(mutated)
            if rejected.returncode not in (2, 4):
                raise RuntimeError(f"{label} returned {rejected.returncode}, stderr={rejected.stderr[:512]!r}")
            total += 1
        print(f"{total} malformed archives rejected, seed={args.seed}")


if __name__ == "__main__":
    main()
