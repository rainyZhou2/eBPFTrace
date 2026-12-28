# SPDX-License-Identifier: Apache-2.0
"""Export one host's immutable Kubernetes PodList and CMDB snapshot."""

import argparse
import json
import sys

from _records import Batch, InvalidCapture, canonical, digest, identity, number, require, token
from etrace_storage import unique_object


def export(source, *, job, host, cluster):
    try:
        batch = Batch(source, job, host, cluster)
        api, inventory = source["kubernetes"], source["cmdb"]
        node, pods = api["node"], api["pods"]
        uid = token(node["metadata"]["uid"])
        boot = token(node["status"]["nodeInfo"]["bootID"])
        require(node["metadata"]["name"] == host and inventory["node_uid"] == uid
                and inventory["boot_id"] == boot, "host generation mismatch")
        require(not pods["metadata"].get("continue") and len(pods["items"]) <= 4096, "incomplete PodList")
        version = token(pods["metadata"]["resourceVersion"])
        generation = number(inventory["generation"])
        machine = identity("host_boot", host, digest(uid, boot), generation)

        def emit(a, relation, b, **path):
            binding = dict(resource_a=a, resource_b=b, relation=relation, cluster=cluster,
                           snapshot_id=batch.snapshot, observed_at_ns=str(batch.observed),
                           valid_from_ns=str(batch.start), valid_until_ns=str(batch.stop),
                           generation=str(batch.generation), complete=True, mapping_quality="authoritative",
                           policy_hash=batch.policy, source="kubernetes:" + digest(version)
                           if relation in ("part_of", "runs_on") else "cmdb", **path)
            batch.emit(host, (a, relation, b, path.get("path_set")), batch.observed, topology_binding=binding)

        emit(machine, "located_in", identity("rack", cluster, inventory["rack"], generation))
        for pod in pods["items"]:
            meta = pod["metadata"]
            if pod["spec"].get("nodeName") != host or meta.get("labels", {}).get("job") != job:
                continue
            pod_id = identity("pod", cluster, token(meta["uid"]), 1)
            emit(pod_id, "runs_on", machine)
            for container in pod["status"]["containerStatuses"]:
                runtime, sep, instance = container["containerID"].partition("://")
                require(sep and token(runtime) and token(instance), "invalid container identity")
                emit(identity("container", host, digest(boot, runtime, instance),
                              number(container["restartCount"], 0) + 1), "part_of", pod_id)
        nics = {}
        for port in inventory["nics"]:
            name = token(port["id"])
            require(name not in nics, "duplicate NIC")
            nics[name] = identity("nic", host, name, port["generation"])
            emit(nics[name], "attached_to", machine)
        groups = set()
        for group in inventory["paths"]:
            nic, name = group.get("nic"), token(group["id"])
            require((nic, name) not in groups and (nic is None or nic in nics), "invalid path group")
            groups.add((nic, name))
            count = number(group["count"], 1, 64)
            required = number(group["required"], 1, count)
            require(len(group["members"]) == count, "incomplete path set")
            for member in group["members"]:
                require(type(member["available"]) is bool, "unknown path status")
                target = identity("switch" if nic else "power_feed", cluster, member["id"],
                                  member.get("generation", generation))
                emit(nics[nic] if nic else machine, "connected_to" if nic else "powered_by", target,
                     path_set=name, path_count=count, minimum_paths=required, available=member["available"])
        batch.events.sort(key=lambda e: e["id"]["source_instance"])
        return batch.result()
    except (KeyError, TypeError, AttributeError) as exc:
        raise InvalidCapture("invalid inventory") from exc


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for flag in ("job", "host", "cluster"):
        parser.add_argument("--" + flag, required=True)
    args = parser.parse_args()
    try:
        source = sys.stdin.buffer.read((16 << 20) + 1)
        require(len(source) <= 16 << 20, "oversize inventory")
        result = export(json.loads(source, object_pairs_hook=unique_object), **vars(args))
    except (ValueError, RecursionError):
        parser.error("invalid or incomplete inventory")
    print(canonical(result))


if __name__ == "__main__":
    main()
