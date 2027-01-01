# SPDX-License-Identifier: Apache-2.0
"""Capture one read-only phase over authenticated TLS. No fault injection."""

import argparse
from contextlib import closing
from http.client import HTTPSConnection, HTTPException
from pathlib import Path
import signal
import socket
import ssl
import time
from urllib.parse import urlencode

from domain_review import MAX_CAPTURE_NS, PHASES, lease_name, pinned, validate_plan, verify_phase
from assurance import cli, digest, encoded, number, parse, require, save, token

TIMEOUT_S = 3
LIMIT = 1 << 20
STATE = """SELECT replica_name,zookeeper_path,is_readonly,is_session_expired,total_replicas,
           active_replicas,replica_is_active FROM system.replicas
           WHERE database='etrace' AND table='causality_diagnoses_v1_local' LIMIT 2 FORMAT JSONEachRow"""
HISTORY = """SELECT revision,min(cutoff) AS observed_cutoff,
             lower(hex(SHA256(concat(any(input_hash),any(data))))) AS publication_sha256,
             uniqExact(tuple(input_hash,data,cutoff)) AS variants
             FROM etrace.causality_diagnoses_v1_local
             WHERE kind=2 AND tenant={tenant:String} AND id={diagnosis:String}
             GROUP BY revision ORDER BY revision LIMIT 129 FORMAT JSONEachRow"""


def get(context, host, port, path, headers=None):
    with closing(HTTPSConnection(host, port, timeout=TIMEOUT_S, context=context)) as conn:
        conn.request("GET", path, headers=headers or {})
        response = conn.getresponse()
        require(response.status == 200, f"unexpected HTTP status {response.status}")
        data = response.read(LIMIT+1)
        require(len(data) <= LIMIT, "oversized HTTP readback")
        return data


def storage(context, plan, host, username):
    def select(query, **params):
        parameters = dict(query=query, **params)
        data = get(context, host["clickhouse"], plan["clickhouse_port"], "/?" + urlencode(parameters),
                   {"X-ClickHouse-User": username, "X-ClickHouse-SSL-Certificate-Auth": "on"})
        return [parse(line) for line in data.splitlines()]

    states = select(STATE)
    require(len(states) == 1, "replicated local table missing")
    history = select(HISTORY, param_tenant=plan["tenant"], param_diagnosis=plan["diagnosis_id"])
    for row in history:
        row["cutoff"] = row.pop("observed_cutoff")
        for field in ("revision", "cutoff", "variants"):
            value = row[field]
            if isinstance(value, str):
                require(value.isascii() and value.isdecimal() and len(value) <= 20, "invalid ClickHouse number")
                row[field] = int(value)
    return dict(state=states[0], history=history)


def keeper(context, host, port):
    def inspect(command):
        with socket.create_connection((host, port), TIMEOUT_S) as tcp:
            with context.wrap_socket(tcp, server_hostname=host) as stream:
                stream.sendall(command)
                with stream.makefile("rb") as reader:
                    data = reader.read(65537)
        require(0 < len(data) <= 65536, "invalid Keeper response")
        fields = {}
        for line in data.decode().splitlines():
            if not line.strip():
                continue
            key, *values = line.split("=", 1) if command == b"conf" else line.split(None, 1)
            if key in ("server_id", "zk_server_state", "zk_synced_followers"):
                require(len(values) == 1 and key not in fields, "ambiguous Keeper response")
                fields[key] = values[0]
        return fields

    config, health = inspect(b"conf"), inspect(b"mntr")
    state = health["zk_server_state"]
    return dict(server_id=int(config["server_id"]), state=state,
                synced=int(health["zk_synced_followers"]) if state == "leader" else None)


def expect_offline(host, port):
    try:
        with socket.create_connection((host, port), TIMEOUT_S):
            raise ValueError("registered victim endpoint still accepts connections")
    except TimeoutError:
        return "tcp_timeout"
    except ConnectionRefusedError:
        return "tcp_refused"


def readiness(obj):
    ready = [c["status"] for c in obj["status"]["conditions"] if c["type"] == "Ready"]
    require(len(ready) == 1 and obj["metadata"].get("deletionTimestamp") is None, "ambiguous readiness")
    return ready[0]


def capture(plan, phase, prior, contexts, username):
    def api(path):
        return parse(get(contexts["kube"], plan["api"], plan["api_port"], path))

    start = number(time.time_ns(), "capture start", plan["start_ns"], plan["expires_ns"])
    cluster = api("/api/v1/namespaces/kube-system")["metadata"]["uid"]
    require(plan["cluster_uid"] == cluster, "wrong cluster")
    namespace = plan["namespace"]
    lease = f"/apis/coordination.k8s.io/v1/namespaces/{namespace}/leases/{lease_name(plan)}"
    before = api(lease)
    members = {}
    for host in plan["hosts"]:
        node = api("/api/v1/nodes/" + host["node"])
        pod = api(f"/api/v1/namespaces/{namespace}/pods/" + host["worker"])
        meta = node["metadata"]
        require(meta["name"] == host["node"] and pod["spec"]["nodeName"] == host["node"]
                and pod["metadata"]["name"] == host["worker"], "wrong host or worker")
        isolated = phase in ("isolated", "takeover") and host["node"] == plan["victim"]
        offline = {service: expect_offline(host[service], plan[service+"_port"])
                   for service in ("keeper", "clickhouse")} if isolated else {}
        members[host["node"]] = dict(
            node_uid=meta["uid"], zone=meta["labels"]["topology.kubernetes.io/zone"], offline=offline,
            provider_id=node["spec"]["providerID"], ready=readiness(node), pod_uid=pod["metadata"]["uid"],
            worker_ready=readiness(pod) == "True",
            keeper=None if isolated else keeper(contexts["keeper"], host["keeper"], plan["keeper_port"]),
            storage=None if isolated else storage(contexts["clickhouse"], plan, host, username))
    after = api(lease)
    require(before["metadata"]["resourceVersion"] == after["metadata"]["resourceVersion"],
            "Lease changed during phase")
    meta = after["metadata"]
    after["metadata"] = {k: meta[k] for k in ("name", "namespace", "uid", "resourceVersion", "deletionTimestamp")
                         if k in meta}
    after["metadata"]["annotations"] = {"etrace.io/publication": meta["annotations"]["etrace.io/publication"]}
    record = dict(plan_sha256=digest(encoded(plan)), prior_sha256=prior, phase=phase, cluster_uid=cluster,
                  started_ns=start, ended_ns=number(time.time_ns(), "end", start+1, plan["expires_ns"]),
                  lease=after, members=members)
    verify_phase(plan, phase, record)
    return record


def tls(directory, service):
    context = ssl.create_default_context(cafile=directory / f"{service}-ca.pem")
    context.load_cert_chain(directory / f"{service}.pem", directory / f"{service}.key")
    return context


def expired(_signal, _frame):
    raise ValueError("phase deadline exceeded")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("plan", type=Path)
    parser.add_argument("phase", choices=PHASES)
    parser.add_argument("out", type=Path)
    parser.add_argument("--plan-sha256", required=True)
    parser.add_argument("--prior-sha256")
    parser.add_argument("--certs", required=True, type=Path)
    parser.add_argument("--clickhouse-user", required=True)
    args = parser.parse_args()
    plan = validate_plan(pinned(args.plan, args.plan_sha256))
    index = PHASES.index(args.phase)
    if index:
        previous = pinned(args.out / f"{PHASES[index-1]}.json", args.prior_sha256)
        verify_phase(plan, PHASES[index-1], previous)
    else:
        require(args.prior_sha256 is None, "unexpected prior")
    contexts = {name: tls(args.certs, name) for name in ("kube", "clickhouse", "keeper")}
    signal.signal(signal.SIGALRM, expired)
    signal.alarm(MAX_CAPTURE_NS // 10**9)
    try:
        record = capture(plan, args.phase, args.prior_sha256, contexts, token(args.clickhouse_user, "user"))
    except HTTPException as error:
        raise ValueError("invalid service response") from error
    finally:
        signal.alarm(0)
    pin = save(args.out / f"{args.phase}.json", record)
    return dict(status="OBSERVED", phase=args.phase, sha256=pin, release_eligible=False)


if __name__ == "__main__":
    raise SystemExit(cli(main))
