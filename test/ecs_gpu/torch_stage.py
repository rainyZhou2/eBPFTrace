"""Transfer only the public, digest-pinned PyTorch wheel across the private lab network."""

import hashlib
import ipaddress
import socket
import subprocess
import sys
import time
from pathlib import Path

WHEEL = Path("torch.part")
SIZE = 821154516
SHA = "fe955951bdf32d182ee8ead6c3186ad54781492bf03d547d31771a01b3d6fb7d"
PORT = 36785


def verify():
    digest = hashlib.sha256()
    with WHEEL.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    if digest.hexdigest() != SHA or WHEEL.stat().st_size != SIZE:
        raise ValueError("torch wheel digest")
    print(SHA, "torch==2.7.1", flush=True)


def stage(index, hosts):
    if not all(ipaddress.IPv4Address(h).is_private for h in hosts) or len(set(hosts)) != 2:
        raise ValueError("supply private addresses of two lab nodes")
    if index == 1:
        verify()
        with socket.socket() as listener:
            listener.settimeout(60)
            listener.bind((hosts[1], PORT))
            listener.listen(1)
            conn, peer = listener.accept()
            with conn, WHEEL.open("rb") as wheel:
                if peer[0] != hosts[0]:
                    raise PermissionError("unexpected recipient")
                conn.settimeout(30)
                if conn.sendfile(wheel) != SIZE:
                    raise IOError("incomplete send")
    elif index == 0:
        for retry in range(45):
            try:
                conn = socket.create_connection((hosts[1], PORT), timeout=5)
                break
            except ConnectionRefusedError:
                if retry == 44:
                    raise
                time.sleep(1)
        with conn, Path("download.whl").open("xb") as out:
            conn.settimeout(30)
            left = SIZE
            while left:
                data = conn.recv(min(1024 * 1024, left))
                if not data:
                    raise EOFError("wheel truncated")
                out.write(data)
                left -= len(data)
        if WHEEL.exists():
            WHEEL.rename("cancelled.part")
        Path("download.whl").rename(WHEEL)
    else:
        raise ValueError("node index")
    verify()
    subprocess.run([sys.executable, "-m", "zipfile", "-e", str(WHEEL), "tensor"], timeout=120, check=True)


if __name__ == "__main__":
    stage(int(sys.argv[1]), sys.argv[2:])
