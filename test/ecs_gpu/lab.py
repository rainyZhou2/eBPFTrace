"""Controller utilities. Reuse already authenticated SSH sessions, never copy credentials."""

import ipaddress
import os
import re
import shlex
import subprocess
import tempfile
from pathlib import Path

from evidence import archive

ROOT = os.environ["LAB_REMOTE"]
HOSTS = [str(ipaddress.IPv4Address(x)) for x in os.environ["LAB_HOSTS"].split(",")]
NET = [str(ipaddress.IPv4Address(x)) for x in os.environ["LAB_NET"].split(",")]
if (
    len(HOSTS) != 2
    or len(set(HOSTS)) != 2
    or len(set(NET)) != 2
    or len(NET) != 2
    or not re.fullmatch("/var/tmp/etrace-[A-Za-z0-9]+", ROOT)
):
    raise ValueError("expected two private lab hosts and a unique staging directory")
if any(not ipaddress.IPv4Address(x).is_private for x in NET):
    raise ValueError("private network required")
os.umask(0o077)
ENV = f"""set -eu; umask 077; cd {ROOT}; export TMPDIR=$PWD HOME=$PWD PYTHONDONTWRITEBYTECODE=1 PATH=/usr/local/cuda-12.8/bin:/usr/local/openmpi/bin:$PATH LD_LIBRARY_PATH=/usr/local/cuda-12.8/lib64:/usr/local/nccl_cuda_12.8/lib:/usr/local/cuda-12.8/extras/CUPTI/lib64:/usr/local/openmpi/lib NCCL_SOCKET_IFNAME==eth0 NCCL_SOCKET_FAMILY=AF_INET; """


def ssh(i):
    ctrl = os.environ["LAB_CTRL"]
    return [
        "ssh",
        "-F",
        "/dev/null",
        "-o",
        "BatchMode=yes",
        "-o",
        "StrictHostKeyChecking=yes",
        "-o",
        "UserKnownHostsFile=" + ctrl + "/known",
        "-o",
        "ConnectTimeout=10",
        "-o",
        "ServerAliveInterval=10",
        "-o",
        "ServerAliveCountMax=3",
        "-S",
        ctrl + "/s" + str(i),
        "root@" + HOSTS[i],
    ]


def fetch(job, i):
    if not re.fullmatch("[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}", job) or i not in (0, 1):
        raise ValueError("invalid result directory")
    output = Path(f"{job}-{i}.tgz")
    manifest = output.with_suffix(".sha256")
    if output.exists() or manifest.exists():
        raise FileExistsError(output)
    with tempfile.TemporaryDirectory(dir=".", prefix=".download-") as stage:
        folder = Path(stage)
        with (folder / output).open("xb") as out:
            subprocess.run(
                ssh(i) + [ENV + f"test -d {job}; tar czf - {job}"],
                stdout=out,
                check=True,
                timeout=200,
            )
        args = shlex.join(["find", job, "-type", "f", "-exec", "sha256sum", "{}", "+"])
        with (folder / manifest).open("xb") as target:
            subprocess.run(ssh(i) + [ENV + args], stdout=target, timeout=45, check=True)
        files = archive(folder, job, i)
        if not files:
            raise ValueError("empty result")
        os.link(folder / manifest, manifest)
        try:
            os.link(folder / output, output)
        except OSError:
            manifest.unlink()
            raise
    print(output, len(files), "verified", flush=True)


if __name__ == "__main__":
    import sys

    for job in sys.argv[1:]:
        for i in range(2):
            fetch(job, i)
