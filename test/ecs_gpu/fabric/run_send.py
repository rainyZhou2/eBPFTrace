#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Relay an RC SEND over two pinned SSH control sessions and preserve both evidence archives."""

import argparse
import contextlib
import ipaddress
import json
from pathlib import Path
import re
import secrets
import shlex
import signal
import subprocess
import sys
import tarfile

if __package__:
    from .review import integer, parse, require, token
else:
    from review import integer, parse, require, token

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from evidence import archive


def addresses(values):
    allowed = [ipaddress.IPv4Network(cidr) for cidr in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16")]
    ips = [ipaddress.IPv4Address(value) for value in values]
    require(len(ips) == len(set(ips)) == 2 and all(any(ip in subnet for subnet in allowed) for ip in ips),
            "two distinct private CM addresses required")
    return list(map(str, ips))


def relay(children, journal, job, sender):
    def write(index, row):
        children[index].stdin.write(json.dumps(row).encode() + b"\n")
        children[index].stdin.flush()

    def read(index, kind):
        line = children[index].stdout.readline(4097)
        require(0 < len(line) <= 4096 and line.endswith(b"\n"), f"node {index} missing {kind}")
        row = parse(line)
        require(isinstance(row, dict), "malformed control message")
        print(json.dumps(dict(node=index, record=row)), file=journal, flush=True)
        if row.get("kind") == "unavailable":
            raise Unavailable("clock or hardware unavailable")
        require(row["kind"] == kind, f"node {index} unexpected {kind} response")
        return row

    rx = 1 - sender
    ready = [read(i, "ready") for i in range(2)]
    require(ready[rx]["role"] == "recv" and ready[sender]["role"] == "send"
            and len({token(r["host"]) for r in ready}) == 2 and all(r["job"] == job for r in ready),
            "control endpoint mismatch")
    start = dict(kind="start", token=secrets.token_hex(16), epoch=secrets.randbits(62) + 1)
    print(json.dumps(dict(record=start)), file=journal, flush=True)
    write(rx, start)
    read(rx, "listening")
    write(sender, start)
    peers = [read(i, "endpoint") for i in range(2)]
    require(peers[0]["instance"] != peers[1]["instance"], "reused endpoint identity")
    for i, row in enumerate(peers):
        fields = ("port", "qp", "lifetime", "query_rc", "qp_port", "state", "dest_qpn", "cm_port",
                  "device_rc", "port_rc", "port_count", "state_port", "link_layer")
        require(all(type(row[name]) is int for name in fields) and row["host"] == ready[i]["host"]
                and row["port"] == 1 and 0 < integer(row["qp"]) < 1 << 32
                and row["lifetime"] == start["epoch"] and re.fullmatch("[0-9a-f]{32}", row["instance"]),
                "stale or malformed endpoint")
        if (row["query_rc"] or row["qp_port"] not in (0, 1) or row["state"] != 3
                or row["dest_qpn"] != peers[1-i]["qp"] or row["cm_port"] != 1
                or (not row["qp_port"] and (row["device_rc"] or row["port_rc"] or row["port_count"] != 1
                                              or row["state_port"] != 4 or row["link_layer"] != 2))):
            raise Unavailable("provider does not attest the requested RTS endpoints")
    for i in range(2):
        write(i, peers[1-i])
    write(sender, read(rx, "posted"))
    frame = read(sender, "receipt")
    require(len(frame["bytes"]) == 175 and all(type(x) is int and 0 <= x <= 255 for x in frame["bytes"]),
            "invalid receipt frame")
    write(rx, frame)
    for i in range(2):
        row = read(i, "done")
        require(row["bytes"] == 4096 and row["dropped"] == 0, "incomplete SDK transfer")
    for i in (rx, sender):
        write(i, dict(kind="finish"))
    for i in range(2):
        row = read(i, "closed")
        require(row["exit"] == 0 and row["events"] == 3, "incomplete capture")
    return start


class Unavailable(RuntimeError):
    pass


def collect(fetch, job, count, journal):
    failures = []
    for node in range(count):
        try:
            fetch(job, node)
        except (OSError, subprocess.SubprocessError, ValueError, EOFError, tarfile.TarError) as exc:
            failures.append(node)
            print(json.dumps(dict(node=node, fetch_error=type(exc).__name__)), file=journal, flush=True)
    require(not failures, f"missing verified archives on nodes {failures}")


def run(args):
    import lab
    job = args.job
    require(re.fullmatch("[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}", job) and 1024 <= args.port <= 65535, "bad job or port")
    hca, ips = token(args.hca), addresses(args.ip)
    require(not any(Path(f"{job}-{i}.{suffix}").exists() for i in range(2) for suffix in ("tgz", "sha256")),
            "existing capture")
    children = []
    with contextlib.ExitStack() as stack:
        journal = stack.enter_context(Path(job + "-control.jsonl").open("x"))
        try:
            signal.alarm(75)
            for i in range(2):
                role = "send" if i == args.sender else "recv"
                args_node = ["timeout", "-k", "3", "68", "python3", "-B", "../fabric/send_node.py",
                             job, role, ips[i], ips[1-i], str(args.port), hca]
                cmd = (lab.ENV + 'export LD_LIBRARY_PATH="$PWD/adapter:$LD_LIBRARY_PATH"; '
                       + f"mkdir {job}; cd {job}; " + shlex.join(args_node))
                err = stack.enter_context(Path(f"{job}-{i}.err").open("xb"))
                children.append(subprocess.Popen(lab.ssh(i) + [cmd], stdin=subprocess.PIPE,
                                                 stdout=subprocess.PIPE, stderr=err))
            plan = relay(children, journal, job, args.sender)
            require([p.wait(timeout=8) for p in children] == [0, 0], "remote process failed")
        finally:
            signal.alarm(0)
            for child in children:
                with contextlib.suppress(BrokenPipeError):
                    child.stdin.close()
            for child in children:
                try:
                    child.wait(timeout=12)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait(timeout=4)
                child.stdout.close()
            collect(lab.fetch, job, len(children), journal)
    payload = bytes((ord(plan["token"][i % 32]) + i) & 255 for i in range(4096))
    for i in range(2):
        files = archive(Path("."), job, i)
        require(files["payload.bin"] == payload and len(files["verbs.jsonl"].splitlines()) == 3
                and len(files["transfer.jsonl"].splitlines()) == (1 if args.sender == i else 2),
                "incomplete export or payload mismatch")
    return dict(status="PAYLOAD_VERIFIED", job=job, sender=args.sender, bytes=len(payload), query_verified=False)


def timeout(*_):
    raise TimeoutError("control deadline")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--job", required=True)
    parser.add_argument("--sender", required=True, type=int, choices=(0, 1))
    parser.add_argument("--ip", required=True, nargs=2)
    parser.add_argument("--hca", required=True)
    parser.add_argument("--port", required=True, type=int)
    signal.signal(signal.SIGALRM, timeout)
    try:
        print(json.dumps(run(parser.parse_args())))
    except Unavailable as exc:
        print(json.dumps(dict(status="UNAVAILABLE", reason=str(exc))))
        sys.exit(77)
