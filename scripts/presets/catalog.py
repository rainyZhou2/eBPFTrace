import json
import re
import shutil
import tempfile
from dataclasses import dataclass, replace
from pathlib import Path


@dataclass(frozen=True)
class Profile:
    sample_percent: int
    event_rate: int
    probes: tuple
    providers: tuple
    tags: tuple = ()

    @property
    def gpu(self):
        return "etrace-cupti" in self.providers


PORTS = {"agent": 9431, "collector": 9432, "query": 9433, "graph-worker": 9434}


def admin(role):
    return dict(listen=f"127.0.0.1:{PORTS[role]}")


BASE = ("sched_detail", "cgroup_quota", "futex_sync", "block_io")
GPU = ("etrace-cupti", "etrace-pytorch", "etrace-workload")
TRAINING = GPU + ("etrace-nccl", "etrace-pytorch-fr")
LOCAL = {
    "local": Profile(10, 2500, BASE, ()),
    "local-low-overhead": Profile(5, 1500, BASE, ()),
    "local-training": Profile(5, 1500, BASE, TRAINING, (33, 35)),
    "local-inference": Profile(5, 1500, BASE, GPU, (35, 37)),
}
PROFILES = {
    **LOCAL,
    "doctor": Profile(0, 0, (), ()),
    "cpu": Profile(10, 5000, BASE + ("vm_reclaim",), ()),
    "gpu-training": Profile(10, 10000, BASE + ("nvidia_driver", "gpu_uvm"), TRAINING, (33, 35)),
    "nccl": Profile(5, 5000, BASE + ("nvidia_driver", "tcp_socket"), TRAINING, (33,)),
    "inference": Profile(5, 2500, BASE + ("net_epoll", "nvidia_driver"), GPU, (35, 37)),
    "sdk-only": Profile(0, 2500, (), ("etrace-workload", "etrace-pytorch"), (35, 37)),
}


def required(name):
    return "${" + name + ":?" + name + " required}"


def validate_overrides(profile_name, overrides):
    if not overrides:
        return None
    if profile_name == "doctor" or not isinstance(overrides, dict):
        raise ValueError("overrides require a target profile mapping")
    unknown = set(overrides) - {"sample_percent", "event_rate"}
    if unknown:
        raise ValueError("unsupported profile override key")
    cleaned = {}
    if "sample_percent" in overrides and overrides["sample_percent"] is not None:
        val = overrides["sample_percent"]
        min_pct = 0 if profile_name == "sdk-only" else 1
        if type(val) is not int or not (min_pct <= val <= 100):
            raise ValueError("sample_percent override out of range")
        cleaned["sample_percent"] = val
    if "event_rate" in overrides and overrides["event_rate"] is not None:
        val = overrides["event_rate"]
        if type(val) is not int or not (100 <= val <= 50000):
            raise ValueError("event_rate override out of range")
        cleaned["event_rate"] = val
    return cleaned or None


def effective_profile(plan):
    base = PROFILES[plan["profile"]]
    overrides = validate_overrides(plan["profile"], plan.get("overrides"))
    return replace(base, **overrides) if overrides else base


def inventory(profile, tenant, job, targets, cluster, overrides=None):
    clean_overrides = validate_overrides(profile, overrides)
    if profile == "doctor":
        if tenant or job or targets or cluster:
            raise ValueError("doctor runs locally without a deployment inventory")
        return {"profile": profile}
    if not all(isinstance(value, str) and re.fullmatch(r"[a-zA-Z0-9_-][a-zA-Z0-9_.-]{0,63}", value) for value in (tenant, job)):
        raise ValueError("expected tenant and job identifiers of up to 64 characters")
    if not isinstance(cluster, str) or cluster and not re.fullmatch(r"[a-zA-Z_][a-zA-Z0-9_]{0,127}", cluster):
        raise ValueError("invalid ClickHouse cluster")
    if profile in LOCAL and cluster:
        raise ValueError("local profiles do not accept a ClickHouse cluster")
    if not (2 if profile == "nccl" else 1) <= len(targets) <= 256:
        raise ValueError("expected 1-256 targets, at least two for nccl")
    nodes = {}
    for target in targets:
        host, _, pid = target.partition("=")
        if (not re.fullmatch(r"[a-z0-9][a-z0-9.-]{0,126}", host) or host in nodes or
                not re.fullmatch(r"[1-9][0-9]{0,9}", pid) or int(pid) > 2147483647):
            raise ValueError("expected a unique host=pid per target")
        nodes[host] = int(pid)
    plan = dict(profile=profile, tenant=tenant, job=job, nodes=nodes, cluster=cluster)
    if clean_overrides:
        plan["overrides"] = clean_overrides
    return plan


def storage(cluster, migrate=False):
    return dict(driver="clickhouse", options=dict(
        addrs=[required("CLICKHOUSE_ADDR")], database="etrace", cluster=cluster,
        username=required("CLICKHOUSE_USER"), password=required("CLICKHOUSE_PASSWORD"),
        tls_ca_file="/keys/clickhouse-ca.pem", dial_timeout="3s", query_timeout="15s",
        max_execution_time="10s", auto_migrate=migrate, causality_enabled=True,
        ttl_days=7, fact_ttl_days=1, diagnosis_ttl_days=14))


def agent(profile, job, host, pid, token):
    linux = bool(profile.probes)
    facts = dict(job_id=job, target_pid=pid, linux_events=linux, adaptive=linux,
                 allowed_probes=list(profile.probes), cluster_tier="medium", clock_mode="kernel",
                 events_per_second=profile.event_rate, probe_cooldown="30s", max_probe_jitter="2s")
    if profile.providers:
        facts.update(sdk_socket=f"/run/etrace/{job}/facts.sock", sdk_peer_pid=pid)
    sources = []
    if linux:
        options = dict(cluster_tier="medium", target_pid=pid, user_stacks=True, chain_depth=4,
                       min_block="1ms", slow_event="20ms", sample_percent=profile.sample_percent,
                       max_events_per_interval=profile.event_rate,
                       policy=dict(enabled=True, min_sample_percent=1, max_sample_percent=profile.sample_percent,
                                   max_events_per_interval=profile.event_rate, target_event_rate=profile.event_rate),
                       gpu=dict(enabled=profile.gpu, launches=profile.gpu, max_launch_rate=20000))
        sources.append(dict(driver="offcpu", options=options))
    return dict(admin=admin("agent"), node=host, interval="1s", sources=sources, causality=facts,
                processors=[dict(driver="container"), dict(driver="symbolize")] if linux else [],
                spool=dict(dir=f"/var/lib/etrace/{job}/spool", max_bytes=512 << 20),
                exporter=dict(driver="grpc", options=dict(target=required("ETRACE_COLLECTOR"),
                              timeout="5s", token=token, tls=dict(enabled=True, ca_file="/keys/ca.pem"))))


def local(profile, tenant, job, host, pid):
    run = f"/run/etrace/{job}"
    facts = dict(job_id=job, target_pid=pid, linux_events=True, clock_mode="kernel",
                 adaptive=False, auto_followups=False, events_per_second=profile.event_rate,
                 batch=dict(max_events=512, max_bytes=1 << 20, max_delay="250ms"),
                 max_cpu_ratio=0.2, max_bpf_cpu_ratio=0.05, max_rss_bytes=256 << 20,
                 max_map_bytes=64 << 20, require_bpf_measurement=True, kill_file=f"{run}/freeze")
    if profile.providers:
        facts.update(sdk_socket=f"{run}/facts.sock", sdk_peer_pid=pid)
    return dict(schema="etrace.local/v1", host_id=host, tenant=tenant,
                state_dir=f"/var/lib/etrace/local/{tenant}/{job}",
                control=dict(socket=f"{run}/control.sock", allowed_uids=[0]),
                baseline=dict(interval="1s", min_block="2ms", sample_percent=profile.sample_percent,
                              chain_depth=1, user_stacks=False, gpu_host_wait=profile.gpu, gpu_launches=False),
                causality=facts,
                recorder=dict(history="300s", segment_bytes=8 << 20, segment_age="5s",
                              history_bytes=512 << 20, archive_bytes=2 << 30, archive_ttl="72h", max_pins=2),
                limits=dict(wal_bytes_total=128 << 20, working_bytes=512 << 20, free_space_floor=1 << 30,
                            write_bytes_per_second=2 << 20, concurrent_solves=1))


def configs(plan):
    profile = effective_profile(plan)
    tenant, job = plan["tenant"], plan["job"]
    if plan["profile"] in LOCAL:
        for host, pid in plan["nodes"].items():
            yield "local-" + host, local(profile, tenant, job, host, pid)
        return
    server = dict(enabled=True, cert_file="/keys/server.pem", key_file="/keys/server.key")
    database = storage(plan["cluster"])
    tokens, grants = [], []
    providers = ("etrace-agent",) + (("etrace-linux", "etrace.offcpu") if profile.probes else ()) + profile.providers
    for index, (host, pid) in enumerate(plan["nodes"].items()):
        token = required(f"ETRACE_INGEST_TOKEN_{index}")
        tokens.append(token)
        grants.extend(dict(job=job, host=host, provider=p, token=token) for p in providers)
        yield "agent-" + host, agent(profile, job, host, pid, token)
    yield "migrate", dict(storage=storage(plan["cluster"], True))
    yield "collector", dict(admin=admin("collector"), grpc=dict(listen=":4317", tls=server), tokens=tokens, causality_tenant=tenant,
                            storage=database, fact_policy=dict(evidence_grants=grants, plan_k8s_enabled=True))
    scopes = [dict(tenant=tenant, jobs=[job], read_only=ro, token=required(token))
              for ro, token in ((True, "ETRACE_READER_TOKEN"), (False, "ETRACE_WRITER_TOKEN"))]
    yield "query", dict(admin=admin("query"), http=dict(listen=":8443", tls=server), auth=dict(scoped_tokens=scopes),
                        rate_limit=dict(enabled=True, rate=20, burst=40), trace_backend=dict(driver="storage"),
                        causality_tenant=tenant, storage=database)
    yield "graph-worker", dict(admin=admin("graph-worker"), tenant=tenant, poll_interval="1s", task_timeout="30s", storage=database,
                              lease=dict(k8s_enabled=True, worker_id=required("ETRACE_WORKER_ID"),
                                         ttl="30s", k8s_timeout="2s"))


def render(plan, out):
    if out.exists() or out.is_symlink():
        raise ValueError("choose a new output directory for this revision")
    stage = Path(tempfile.mkdtemp(prefix=".etrace-", dir=out.parent))
    try:
        (stage / "inventory.json").write_text(json.dumps(plan, indent=2) + "\n")
        if plan["profile"] == "doctor":
            script = stage / "doctor.sh"
            script.write_text("#!/bin/sh\nset -eu\numask 077\nexec etrace doctor -duration 30s -min-block 1ms -slow 20ms -depth 4 -o etrace-report.html\n")
            script.chmod(0o700)
        else:
            for component, config in configs(plan):
                path = stage / (component + ".yaml")
                path.write_text(json.dumps(config, indent=2) + "\n")
                if plan["profile"] in LOCAL:
                    path.chmod(0o600)
        stage.rename(out)
    except BaseException:
        shutil.rmtree(stage)
        raise
