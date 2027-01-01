import json
import re
import signal
import subprocess
import sys
import tarfile
import time
from pathlib import Path

from lab import ROOT as base
from lab import fetch, ssh

job = sys.argv[1]
if not re.fullmatch(r"(old|trace|native|fault|retry|restart|recover|eager|ring|tree)(4|8|16)", job):
    raise ValueError("unsupported trial")
w = str(int(re.search(r"[0-9]+$", job).group()) // 2)
trace = int(not job.startswith(("native", "fault", "retry")))
algorithm = next((a for a in ("ring", "tree") if job.startswith(a)), None)


def expire(*_):
    raise TimeoutError("controller timeout")


signal.signal(signal.SIGALRM, expire)
signal.alarm(210)
program = "collectives.py"
children = []


def broadcast(line):
    for p in children:
        p.stdin.write(str(line) + "\n")
        p.stdin.flush()


def take():
    res = []
    for i, p in enumerate(children):
        line = p.stdout.readline()
        if not line:
            raise RuntimeError(("host failure", i, p.poll()))
        res.append(json.loads(line))
    return res


try:
    for i in range(2):
        cmd = f"set -eu; umask 077; cd {base}; mkdir {job}; export TMPDIR=$PWD HOME=$PWD PYTHONPATH=$PWD/sdk/framework PYTHONDONTWRITEBYTECODE=1 NCCL_SOCKET_IFNAME==eth0 NCCL_SOCKET_FAMILY=AF_INET NCCL_DEBUG=INFO NCCL_DEBUG_SUBSYS=INIT,NET,COLL,GRAPH CAPTURE={trace} TEST_JOB={job} LD_LIBRARY_PATH=/usr/local/cuda-12.8/lib64:/usr/local/nccl_cuda_12.8/lib:/usr/local/cuda-12.8/extras/CUPTI/lib64; cd {job}; export NCCL_DEBUG_FILE=$PWD/init.log; chronyc tracking >clock; exec timeout -k 4 180 python3 -u ../{program} {i} {w}"
        if job.startswith("old"):
            cmd = "export OLD=1; " + cmd
        if job.startswith(("fault", "retry")):
            cmd = "export INJECT_EXIT=1; " + cmd
        if job.startswith("eager"):
            cmd = "export NCCL_RUNTIME_CONNECT=0; " + cmd
        if algorithm:
            cmd = f"export NCCL_ALGO=allreduce:{algorithm}; " + cmd
        children.append(
            subprocess.Popen(
                ssh(i) + [cmd],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=open(job + f"-host{i}.err", "x"),
                text=True,
            )
        )
    uid = take()[0]["uid"]
    broadcast(uid)
    init = take()
    if any(a["initialized"] != int(w) for a in init):
        raise ValueError("init")
    print("NCCL initialized", init, flush=True)
    start = time.time_ns() + 5000000000
    broadcast(start)
    if job.startswith(("fault", "retry")):
        rc = [p.wait(timeout=60) for p in children]
        if any(c == 0 for c in rc):
            raise RuntimeError(("false success", rc))
        print("All interrupted hosts returned nonzero", rc)
        signal.alarm(0)
        for i in range(2):
            fetch(job, i)
        with tarfile.open(f"{job}-1.tgz") as ar:
            victim = int(w) * 2 - 1
            target = json.load(ar.extractfile(f"{job}/{victim}/fault.json"))
            observed = json.load(ar.extractfile(f"{job}/exit-observed.json"))
            if target["rank"] != victim or observed[str(victim)] != 42:
                raise RuntimeError("fault not observed")
        sys.exit(0)
    end = take()
    print("Full buffer checks", end, flush=True)
    rc = [p.wait(timeout=25) for p in children]
    if any(rc) or not all(x["verified"] == int(w) for x in end):
        raise RuntimeError(rc)
    result = dict(start=start, hosts=init, checks=end, exit=rc)
    if algorithm:
        result["allreduce_algorithm_request"] = algorithm
    Path(job + ".json").write_text(json.dumps(result))
finally:
    for p in children:
        if p.poll() is None:
            p.terminate()
            p.wait(timeout=10)

signal.alarm(0)
for i in range(2):
    fetch(job, i)
