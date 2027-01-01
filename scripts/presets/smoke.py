import http.client
import json
import os
import ssl
import subprocess
from dataclasses import dataclass
from pathlib import Path
from typing import Callable

from .catalog import LOCAL, PORTS, PROFILES, configs, inventory
from .checks import (
    Failure,
    check_clock,
    check_socket,
    collector_tls,
    doctor_probe,
    gpu_device,
    lease_access,
    local_admin,
    mapped_library,
    native,
    read_local,
    render_result,
    require,
    setting,
)
from .report import check_auth, diagnose


@dataclass(frozen=True)
class Check:
    name: str
    run: Callable
    prerequisite: bool = False


def load_plan(root):
    doc = read_local(root / "inventory.json")
    if (not isinstance(doc, dict) or not isinstance(doc.get("profile"), str) or doc["profile"] not in PROFILES or
            not isinstance(doc.get("nodes", {}), dict) or
            any(type(pid) is not int for pid in doc.get("nodes", {}).values())):
        raise ValueError("invalid inventory")
    targets = [f"{host}={pid}" for host, pid in doc.get("nodes", {}).items()]
    plan = inventory(
        doc["profile"],
        doc.get("tenant"),
        doc.get("job"),
        targets,
        doc.get("cluster", ""),
        overrides=doc.get("overrides"),
    )
    if plan != doc:
        raise ValueError("inventory does not match deployment format")
    return plan


def inspect_host(pid, profile):
    def available(path):
        require(os.access(path, os.R_OK), f"Missing or unreadable {path}")

    yield Check("proc", lambda: available(f"/proc/{pid}/status"))
    if profile.probes or not profile.providers:
        yield Check("BTF", lambda: available("/sys/kernel/btf/vmlinux"))
        yield Check("cgroup v2", lambda: available("/sys/fs/cgroup/cgroup.controllers"))
    if profile.gpu:
        yield Check("GPU device", gpu_device)
        yield Check("CUPTI", lambda: mapped_library(pid, "libcupti"))
        if "etrace-nccl" in profile.providers:
            yield Check("NCCL", lambda: mapped_library(pid, "libnccl"))


def checks(plan, root, role, node, submit):
    profile = PROFILES[plan["profile"]]
    if role == "doctor":
        yield from inspect_host("self", profile)
        yield Check("Doctor capture and HTML output", doctor_probe)
        return
    if role == "report":
        yield Check("Query TLS and job isolation", lambda: check_auth(plan["job"]), prerequisite=True)
        if submit:
            yield Check("Published diagnosis", lambda: diagnose(plan))
        return
    if role == "local":
        path = root / f"local-{node}.yaml"
        config = dict(configs(plan))[path.stem]
        binary = os.environ.get("ETRACE_BINARY", "etrace")

        def validate():
            require(read_local(path) == config, "Local configuration and inventory differ")
            result = subprocess.run([binary, "agent", "--local", "--config", str(path), "--check-config"],
                                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=10)
            require(result.returncode == 0, "Agent rejected the local configuration")

        def status():
            result = subprocess.run([binary, "status", "--socket", config["control"]["socket"],
                                     "--job", plan["job"], "--format", "json"],
                                    capture_output=True, timeout=10, check=True)
            state = json.loads(result.stdout)
            require(state["host"] == node and state["target_pid"] == plan["nodes"][node],
                    "Agent scope does not match inventory")
            require(state["state"] in ("BASELINE", "TARGETED", "COOLDOWN"), "Agent is degraded")
            return f"Retained history {state['available_before_ms']} ms"

        yield Check("Local configuration", validate, prerequisite=True)
        yield from inspect_host(plan["nodes"][node], profile)
        yield Check("Local capture socket", status)
        if profile.providers:
            yield Check("SDK socket and protocol ABI",
                        lambda: check_socket(Path(config["causality"]["sdk_socket"]), profile))
        return
    name = "agent-" + node if role == "agent" else role
    path = root / (name + ".yaml")
    config = next(cfg for component, cfg in configs(plan) if component == name)

    def verify_config():
        require(read_local(path) == config, "Configuration does not match the selected deployment inventory")
        native(role, path, "-check-config")

    yield Check("Configuration", verify_config, prerequisite=True)
    if role == "agent":
        yield from inspect_host(plan["nodes"][node], profile)
        yield Check("Collector TLS", collector_tls)
        if profile.providers:
            sock = Path(config["causality"]["sdk_socket"])
            yield Check("SDK socket and protocol ABI", lambda: check_socket(sock, profile))
        yield Check("Kernel clock", lambda: check_clock(local_admin(PORTS[role], "/metrics")))
    if role == "query":
        yield Check("ClickHouse schema", lambda: native(role, path, "-check-storage"))
        yield Check("Query TLS and job isolation", lambda: check_auth(plan["job"]))
    if role == "collector":
        def unique_credentials():
            keys = [setting(f"ETRACE_INGEST_TOKEN_{i}") for i in range(len(plan["nodes"]))]
            require(len(set(keys)) == len(keys), "Use distinct per-host ingest credentials")
        yield Check("Host credentials", unique_credentials)
    if role in ("graph-worker", "collector"):
        yield Check("Kubernetes Lease permissions", lease_access)

    def ready():
        local_admin(PORTS[role])

    yield Check("Service readiness", ready)


def smoke(root, role, node, submit, output):
    plan = load_plan(root)
    if ((role == "doctor") != (plan["profile"] == "doctor") or (submit and role != "report") or
            (role == "local") != (plan["profile"] in LOCAL) or
            (role in ("agent", "local") and node not in plan.get("nodes", {})) or
            (role not in ("agent", "local") and node)):
        raise ValueError("select a matching role, node and deployment inventory")
    rows = []
    for check in checks(plan, root, role, node, submit):
        row = dict(check=check.name, status="FAIL")
        try:
            detail = check.run()
            row.update(status="OK", detail=detail or "Verified")
        except Failure as exc:
            row["detail"] = str(exc)
        except ssl.SSLCertVerificationError as exc:
            row["detail"] = f"TLS verification error {exc.verify_code}. Check the CA, expiry and hostname"
        except ssl.SSLError:
            row["detail"] = "Check the TLS certificate, CA chain, expiry and endpoint hostname"
        except (OSError, ValueError, TypeError, KeyError, AttributeError, RecursionError, http.client.HTTPException,
                subprocess.SubprocessError) as exc:
            row["detail"] = f"{type(exc).__name__}. Check service reachability, protocol and file permissions"
        rows.append(row)
        print(json.dumps(row), flush=True)
        if check.prerequisite and row["status"] == "FAIL":
            break
    if output:
        with output.open("x") as stream:
            stream.write(render_result(rows))
    return all(row["status"] == "OK" for row in rows)
