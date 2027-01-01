"""Find the smallest working explicit map cap from a bounded list on a private test PID."""

import argparse
import os
from pathlib import Path
import subprocess
import signal

from faults import terminate
from host_session import running, save, session, wait_for


def measure(binary, folder, lockchain, mode, mib):
    folder.mkdir()
    with (
        (folder / "target.log").open("xb") as log,
        running([lockchain, "1000"], log, stdin=subprocess.PIPE, stdout=log) as target,
    ):
        try:
            with session(binary, folder, target.pid, mode, map_mib=mib) as (agent, client):
                target.stdin.write(b"x")
                target.stdin.flush()
                wait_for(lambda: int(client.get_status()["samples"]) > 0, agent, 10)
                state = client.get_status()
                save(folder / "status.json", state)
                if not 0 < state["map_bytes_estimate"] <= mib << 20:
                    raise ValueError("missing map estimate or map cap exceeded")
                return True
        except RuntimeError:
            if b"BPF map budget cannot fit minimum capacity" not in (folder / "agent.log").read_bytes():
                raise
            return False


def sweep(binary, root, lockchain):
    root.mkdir(mode=0o700)
    for mode in ("standard", "blackbox", "deep"):
        for mib in (64, 96, 128, 192, 256, 384, 512):
            started = measure(binary, root / f"{mode}-{mib}", lockchain, mode, mib)
            print(mode, mib, "active" if started else "budget rejected", flush=True)
            if started:
                break
        else:
            raise RuntimeError(f"no working budget for {mode}")


if __name__ == "__main__":
    os.umask(0o077)
    signal.signal(signal.SIGTERM, terminate)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("out", type=Path)
    parser.add_argument("lockchain", type=Path)
    args = parser.parse_args()
    sweep(args.binary.resolve(strict=True), args.out.absolute(), args.lockchain.resolve(strict=True))
