# SPDX-License-Identifier: Apache-2.0
"""Read-only checks for existing, single-attempt Kubernetes recording Jobs."""

from datetime import datetime, timezone
import http.client
import ipaddress
import re
import ssl
import time

from allocation import read_json
from assurance import identity, number, parse, require
from scheduler_tls import credential, timeout

MAX_RESPONSE = 1 << 20


def name(value):
    require(
        isinstance(value, str)
        and len(value) <= 253
        and all(re.fullmatch("[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?", part) for part in value.split(".")),
        "invalid Kubernetes name",
    )
    return value


def ready(doc):
    states = [row["status"] for row in doc["status"]["conditions"] if row["type"] == "Ready"]
    require(states == ["True"], "Kubernetes object unavailable")


def check_job(job, pod, node, target, endpoint, plan_digest, expires_ns):
    spec = job["spec"]
    status = job["status"]
    start = datetime.fromisoformat(status["startTime"].replace("Z", "+00:00"))
    limit = number(spec["activeDeadlineSeconds"], "Job deadline", 1, 2**31 - 1)
    require(start.tzinfo == timezone.utc, "missing UTC Job start time")
    started = int(start.timestamp() * 10**9)
    require(started <= time.time_ns() < started + limit * 10**9 <= expires_ns, "unbounded Job lifetime")
    number(spec["parallelism"], "parallelism", 1, 1)
    number(spec["completions"], "completions", 1, 1)
    number(spec["backoffLimit"], "retry limit", 0, 0)
    number(status["active"], "active pods", 1, 1)
    require(
        spec.get("suspend", False) is False
        and not status.get("completionTime")
        and not status.get("failed")
        and not status.get("succeeded"),
        "Job is not an active single attempt",
    )
    for meta in (spec["template"]["metadata"], pod["metadata"]):
        annotations = meta["annotations"]
        require(
            annotations["etrace.io/plan-digest"] == plan_digest
            and annotations["etrace.io/rank"] == str(target["rank"]),
            "recording scope changed",
        )
    owners = [ref for ref in pod["metadata"]["ownerReferences"] if ref.get("controller") is True]
    require(
        len(owners) == 1
        and owners[0]["apiVersion"] == "batch/v1"
        and owners[0]["kind"] == "Job"
        and owners[0]["name"] == job["metadata"]["name"]
        and owners[0]["uid"] == job["metadata"]["uid"],
        "unexpected Pod controller",
    )
    require(
        pod["spec"]["nodeName"] == node["metadata"]["name"]
        and pod["spec"]["hostPID"] is True
        and pod["spec"]["restartPolicy"] == "Never"
        and pod["status"]["phase"] == "Running"
        and str(ipaddress.ip_address(pod["status"]["podIP"])) == endpoint
        and node["status"]["nodeInfo"]["bootID"] == target["boot_id"],
        "recording placement changed",
    )
    ready(node)
    ready(pod)


class KubernetesJobs:
    def __init__(self, path, plan_digest, endpoints, expires_ns):
        config = read_json(credential(path), 2 << 20)
        require(
            set(config)
            == {"schema", "plan_digest", "namespace", "ip", "port", "ca", "certificate", "key", "slots"}
            and config["schema"] == "etrace.kubernetes-jobs/v1"
            and config["plan_digest"] == plan_digest
            and isinstance(config["slots"], dict)
            and config["slots"].keys() == endpoints.peers.keys(),
            "Kubernetes allocation mismatch",
        )
        self.namespace = name(config["namespace"])
        require("." not in self.namespace, "invalid namespace")
        self.plan_digest = plan_digest
        self.expires_ns = expires_ns
        self.slots = config["slots"]
        self.peers = endpoints.peers
        unique = set()
        for entry in self.slots.values():
            require(set(entry) == {"job", "job_uid", "pod", "pod_uid", "node"}, "invalid Job binding")
            for key in ("job", "pod", "node"):
                name(entry[key])
            for uid in identity(entry, "job_uid", "pod_uid"):
                require(uid not in unique, "repeated Kubernetes identity")
                unique.add(uid)
        require(isinstance(config["ip"], str) and "%" not in config["ip"], "invalid API address")
        address = ipaddress.ip_address(config["ip"])
        require(not address.is_unspecified and not address.is_multicast, "invalid API address")
        self.api = str(address), number(config["port"], "API port", 1, 65535)
        self.context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        self.context.load_verify_locations(cafile=credential(config["ca"]))
        self.context.load_cert_chain(
            credential(config["certificate"]), credential(config["key"]), password=lambda: b""
        )

    def get(self, path, api, kind, expected_name, uid, deadline):
        conn = http.client.HTTPSConnection(*self.api, context=self.context, timeout=min(2, timeout(deadline)))
        try:
            conn.request("GET", path, headers={"Accept": "application/json"})
            response = conn.getresponse()
            require(response.status == 200, f"Kubernetes {kind} unavailable ({response.status})")
            data = bytearray()
            while len(data) <= MAX_RESPONSE:
                timeout(deadline)
                block = response.read1(min(65536, MAX_RESPONSE + 1 - len(data)))
                if not block:
                    break
                data.extend(block)
            require(len(data) <= MAX_RESPONSE and not response.length, "invalid Kubernetes response size")
        except http.client.HTTPException as error:
            raise ValueError("invalid Kubernetes response") from error
        finally:
            conn.close()
        doc = parse(data)
        meta = doc["metadata"]
        require(
            doc["apiVersion"] == api
            and doc["kind"] == kind
            and meta["name"] == expected_name
            and meta["uid"] == uid
            and meta.get("namespace") == (None if kind == "Node" else self.namespace)
            and not meta.get("deletionTimestamp")
            and isinstance(meta["resourceVersion"], str)
            and 0 < len(meta["resourceVersion"]) <= 256,
            "Kubernetes identity changed",
        )
        return doc

    def verify(self, slot, target, deadline):
        entry = self.slots[slot]
        ns = self.namespace
        job = self.get(
            f"/apis/batch/v1/namespaces/{ns}/jobs/{entry['job']}",
            "batch/v1",
            "Job",
            entry["job"],
            entry["job_uid"],
            deadline,
        )
        pod = self.get(
            f"/api/v1/namespaces/{ns}/pods/{entry['pod']}",
            "v1",
            "Pod",
            entry["pod"],
            entry["pod_uid"],
            deadline,
        )
        node = self.get(
            f"/api/v1/nodes/{entry['node']}", "v1", "Node", entry["node"], target["node_uid"], deadline
        )
        check_job(job, pod, node, target, self.peers[slot][1][0], self.plan_digest, self.expires_ns)
        return {
            obj["kind"]: {key: obj["metadata"][key] for key in ("uid", "resourceVersion")}
            for obj in (job, pod, node)
        }
