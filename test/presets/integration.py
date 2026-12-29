import contextlib
import json
import os
import re
import secrets
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from etrace_flight_recorder import Collective, EventSender

from scripts.presets.catalog import PORTS
from scripts.presets.checks import local_admin
from scripts.presets.report import query


def run(*args, success=True):
    proc = subprocess.run(args, timeout=90, check=False)
    if (proc.returncode == 0) != success:
        raise RuntimeError(f"unexpected exit {proc.returncode} for {args[0:2]}")


def wait_for(probe, seconds=30):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        try:
            if probe():
                return
        except OSError:
            pass
        time.sleep(0.2)
    raise TimeoutError("service did not become ready")


@contextlib.contextmanager
def service(*args):
    proc = subprocess.Popen(args)
    try:
        wait_for(lambda: local_admin(PORTS[args[1]]))
        yield
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=12)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
            raise
        if proc.returncode != 0:
            raise RuntimeError(f"{args[1]} exited {proc.returncode}")


def publish_sdk():
    sock = Path("/run/etrace/trial/facts.sock")
    wait_for(lambda: json.loads(Path(str(sock) + ".capabilities").read_text())["contract_revision"] == 1, 40)
    run(sys.executable, __file__, "--other-peer", str(sock))
    wait_for(lambda: re.search(r"^etrace_agent_sdk_rejected_total [1-9]", local_admin(PORTS["agent"], "/metrics"),
                               re.MULTILINE))
    with EventSender(str(sock), job_id="trial", host_id="node-a", clock_error_ns=1000) as sender:
        collective = Collective("g", 3, 7, 0, (0, 1), "all_reduce", 32, "float32", 128)
        if not sender.emit(collective, "HOST_ARRIVAL"):
            raise RuntimeError("SDK collective rejected")
        begin = time.time_ns()
        time.sleep(0.02)
        if not sender.emit_latency("TTFT", begin, time.time_ns()):
            raise RuntimeError("SDK observation rejected")


def verify_collective(rows):
    arrivals = [row for row in rows if row["kind"] == "collective"]
    if not any(row["sequence_namespace"] == "torch_pg" and row["membership_epoch"] == "3" and
               row["group"] == "g" and row["collective_sequence"] == "7" for row in arrivals):
        raise RuntimeError("missing collective identity in Query targets")


def exercise(work, profile):
    cli = [sys.executable, "-m", "scripts.presets"]
    run(*cli, "render", profile, "--tenant", "team", "--job", "trial", "--out", work,
        "--target", "node-a=" + str(os.getpid()))
    roles = {"agent": "agent-node-a", "collector": "collector", "query": "query",
             "graph-worker": "graph-worker", "migrate": "migrate"}
    def command(role):
        return [os.environ["ETRACE_BINARY"], role, "-config", work / (roles[role] + ".yaml")]

    def check(role, *args):
        run(*cli, "smoke", "--dir", work, "--role", role, *args)

    run(*command("query"), "-check-storage", success=False)
    run(*command("migrate"))
    run(*command("query"), "-check-storage")
    with contextlib.ExitStack() as stack:
        for role in ("collector", "query", "graph-worker", "agent"):
            stack.enter_context(service(*command(role)))
        for role in ("collector", "query", "graph-worker"):
            check(role)
        if profile == "sdk-only":
            publish_sdk()
        else:
            for _ in range(90):
                time.sleep(0.025)
        api = query()
        reader = os.environ["ETRACE_READER_TOKEN"]
        def heartbeat():
            return api.request("/api/v1/capabilities?node=node-a&job_id=trial", reader)["observations"]
        wait_for(heartbeat)
        state = heartbeat()[0]["health"]["state"]
        smoke = subprocess.run([*cli, "smoke", "--dir", work, "--role", "agent", "--node", "node-a"],
                               capture_output=True, text=True, timeout=35)
        print(smoke.stdout, flush=True)
        failures = [item["check"] for item in map(json.loads, smoke.stdout.splitlines()) if item["status"] != "OK"]
        if state == "CLOCK_UNKNOWN":
            if smoke.returncode != 1 or failures != ["Kernel clock"]:
                raise RuntimeError("clock degradation did not agree with the published heartbeat")
        elif state != "OBSERVED" or smoke.returncode != 0 or failures:
            raise RuntimeError("unhealthy capture: " + state)
        def visible():
            end = time.time_ns() - 1_000_000_000
            return api.request(f"/api/v1/targets?job_id=trial&end_ns={end}", reader)["targets"]
        wait_for(lambda: any(row["kind"] == "observation" for row in visible()))
        if profile == "sdk-only":
            verify_collective(visible())
        elif not any(row["provider"] == "etrace.offcpu" for row in visible()):
            raise RuntimeError("kernel capture did not deliver a raw wait")
        check("report", "--diagnose", "--html", work / "result.html")
        result = (work / "result.html").read_text()
        if "/api/v1/diagnoses/" not in result:
            raise RuntimeError("missing report link")
        if profile == "cpu" and "blocked frames" not in result:
            raise RuntimeError("no original wait verified in CPU report")


if sys.argv[1:2] == ["--other-peer"]:
    with EventSender(sys.argv[2], job_id="trial", host_id="node-a", clock_error_ns=1000) as peer:
        end = time.time_ns()
        if not peer.emit_latency("TTFT", end - 100000, end):
            raise RuntimeError("unable to deliver the other peer's observation to the socket")
    raise SystemExit(0)


with tempfile.TemporaryDirectory() as directory:
    keys = Path("/keys")
    keys.mkdir(mode=0o700)
    Path("/run/etrace/trial").mkdir(mode=0o700, parents=True)
    (keys / "clickhouse-ca.pem").symlink_to("/certs/clickhouse-ca.pem")
    run("openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1", "-subj", "/CN=localhost",
        "-addext", "subjectAltName=DNS:localhost", "-keyout", keys / "server.key", "-out", keys / "server.pem")
    (keys / "ca.pem").symlink_to(keys / "server.pem")
    os.environ.update(ETRACE_COLLECTOR="localhost:4317", ETRACE_QUERY_URL="https://localhost:8443",
                      ETRACE_INGEST_TOKEN_0=secrets.token_hex(32), ETRACE_READER_TOKEN=secrets.token_hex(32),
                      ETRACE_WRITER_TOKEN=secrets.token_hex(32), ETRACE_WORKER_ID="worker-1",
                      CLICKHOUSE_ADDR="localhost:9440")
    exercise(Path(directory) / "revision", os.environ["ETRACE_PRESET_TEST_PROFILE"])
