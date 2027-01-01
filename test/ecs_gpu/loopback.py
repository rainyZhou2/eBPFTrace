"""Recoverable TCP fault experiment. Only the test child's private loopback is modified."""

from pathlib import Path
import json
import os
import select
import socket
import statistics
import struct
import subprocess
import sys
import time


def command(*args):
    return subprocess.check_output(args, timeout=5, text=True)


def counters(sock):
    # Linux tcp_info ABI through tcpi_total_retrans (offset 100).
    return struct.unpack_from(
        "=I", sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_INFO, 104), 100
    )[0]


def measure(conn, peer, label, impairment):
    before = counters(conn), counters(peer)
    if impairment:
        command("tc", "qdisc", "add", "dev", "lo", "root", "netem", *impairment)
    begin = time.time_ns()
    stamps = []
    try:
        for i in range(40):
            sent = bytes([i])
            start = time.monotonic_ns()
            conn.sendall(sent)
            peer.sendall(peer.recv(1))
            if conn.recv(1) != sent:
                raise ValueError("wrong echo")
            stamps.append(time.monotonic_ns() - start)
        after = counters(conn), counters(peer)
        state = command("tc", "-s", "qdisc", "show", "dev", "lo")
    finally:
        if impairment:
            command("tc", "qdisc", "del", "dev", "lo", "root")
    return dict(
        label=label,
        begin_ns=begin,
        end_ns=time.time_ns(),
        netem=impairment,
        socket_retransmissions=sum(after) - sum(before),
        median_ns=statistics.median(stamps),
        samples_ns=stamps,
        qdisc=state,
    )


def child(parent_namespace):
    namespace = os.readlink("/proc/self/ns/net")
    if namespace in (
        parent_namespace,
        os.readlink("/proc/1/ns/net"),
    ) or socket.if_nameindex() != [(1, "lo")]:
        raise RuntimeError("require a new loopback-only network namespace")
    command("ip", "link", "set", "lo", "up")
    if not select.select([sys.stdin], [], [], 30)[0] or sys.stdin.readline() != "go\n":
        raise TimeoutError("session not ready")
    with socket.socket() as server, socket.socket() as conn:
        server.bind(("127.0.0.1", 0))
        server.listen(1)
        conn.settimeout(3)
        conn.connect(server.getsockname())
        server.settimeout(3)
        peer, _ = server.accept()
        with peer:
            peer.settimeout(3)
            for sock in (conn, peer):
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            arms = [
                ("control", []),
                ("jitter", ["delay", "6ms", "2ms"]),
                ("loss", ["loss", "5%"]),
                ("recovery", []),
            ]
            rows = [measure(conn, peer, name, args) for name, args in arms]
            print(
                json.dumps(
                    dict(
                        pid=os.getpid(),
                        namespace=namespace,
                        peer=server.getsockname(),
                        arms=rows,
                    )
                ),
                flush=True,
            )
            if (
                not select.select([sys.stdin], [], [], 40)[0]
                or sys.stdin.readline() != "stop\n"
            ):
                raise TimeoutError("no stop")


def experiment(out):
    sys.path.insert(0, "host/test/ecs_gpu/host")
    from host_session import inspect, running, session, save, snapshot

    out.mkdir(mode=0o700)
    binary = Path("host/etrace").resolve()
    argv = [
        "unshare",
        "--net",
        "--",
        sys.executable,
        "-B",
        __file__,
        "child",
        os.readlink("/proc/self/ns/net"),
    ]
    with (
        (out / "child.log").open("xb") as log,
        running(
            argv, log, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True
        ) as proc,
    ):
        with session(
            binary, out, proc.pid, "deep", probes=["tcp_socket", "net_epoll"]
        ) as (agent, client):
            print("go", file=proc.stdin, flush=True)
            if not select.select([proc.stdout], [], [], 25)[0]:
                raise TimeoutError("no TCP results")
            evidence = json.loads(proc.stdout.readline(1 << 17))
            if evidence["pid"] != proc.pid:
                raise ValueError("target changed")
            save(out / "raw.json", evidence)
            time.sleep(1.1)
            snapshot(client, agent, out, 15000, 400)
            save(out / "status.json", client.get_status())
        print("stop", file=proc.stdin, flush=True)
        if proc.wait(timeout=4):
            raise RuntimeError("TCP experiment failed")
    inspect(binary, out / "snapshot.etrace")
    print(
        json.dumps(
            [
                (s["label"], s["median_ns"], s["socket_retransmissions"])
                for s in evidence["arms"]
            ]
        )
    )


if __name__ == "__main__":
    if sys.argv[1] == "child":
        child(sys.argv[2])
    else:
        experiment(Path(sys.argv[1]).resolve())
