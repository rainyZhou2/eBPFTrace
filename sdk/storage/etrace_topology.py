# SPDX-License-Identifier: Apache-2.0
"""Export one host's immutable Kubernetes and CMDB relationship history."""

import argparse
from bisect import bisect_right
import json
import sys

from _inventory import Inventory
from _records import Batch, InvalidCapture, canonical, digest, identity, number, require, token
from etrace_storage import unique_object


def _paths(inventory, machine, generation, host, cluster, emit):
    for rack, period, _ in inventory.entries("rack"):
        emit(machine, "located_in", identity("rack", cluster, rack["id"], rack.get("generation", generation)), period)
    nics = {}
    for port, period, _ in inventory.entries("nic"):
        name = token(port["id"])
        source = identity("nic", host, name, port["generation"])
        nics.setdefault(name, []).append((period.stop, period, source))
        emit(source, "attached_to", machine, period)
    for history in nics.values():
        history.sort(key=lambda row: row[0])
    for group, period, _ in inventory.entries("path"):
        nic, name = group.get("nic"), token(group["id"])
        count = number(group["count"], 1, 64)
        required = number(group["required"], 1, count)
        members = group["members"]
        require(len(members) == count == len({token(m["id"]) for m in members}), "incomplete path set")
        history = nics[nic] if nic else [(period.stop, period, machine)]
        cursor = period.start
        for i in range(bisect_right(history, (period.start + 1,)), len(history)):
            _, lifetime, source = history[i]
            segment = period.intersection(lifetime) if nic else period
            require(segment.start == cursor and segment.start < segment.stop, "missing NIC lifetime")
            cursor = segment.stop
            for member in members:
                require(type(member["available"]) is bool, "unknown path status")
                target = identity("switch" if nic else "power_feed", cluster, member["id"],
                                  member.get("generation", generation))
                emit(source, "connected_to" if nic else "powered_by", target, segment.narrow(member),
                     path_set=name, path_count=count, minimum_paths=required, available=member["available"])
            if cursor == period.stop:
                break
        require(cursor == period.stop, "incomplete NIC history")


def export(source, *, job, host, cluster, manifest=False):
    try:
        batch = Batch(source, job, host, cluster)
        api, inventory = source["kubernetes"], source["cmdb"]
        node = api["node"]
        uid = token(node["metadata"]["uid"])
        boot = token(node["status"]["nodeInfo"]["bootID"])
        require(node["metadata"]["name"] == host and inventory["node_uid"] == uid
                and inventory["boot_id"] == boot, "host generation mismatch")
        pods, cmdb = Inventory(batch, api, pods=True), Inventory(batch, inventory)
        generation = number(inventory["generation"])
        machine = identity("host_boot", host, digest(uid, boot), generation)

        def emit(a, relation, b, period, revision=None, **path):
            if period.start >= period.stop:
                return
            observed = max(period.observed, period.closed_at)
            require(observed <= batch.observed, "future inventory observation")
            binding = dict(resource_a=a, resource_b=b, relation=relation, cluster=cluster,
                           snapshot_id=batch.snapshot, observed_at_ns=str(observed),
                           valid_from_ns=str(period.start), valid_until_ns=str(period.stop),
                           generation=str(batch.generation), complete=True, mapping_quality="authoritative",
                           policy_hash=batch.policy, source="kubernetes:" + digest(revision)
                           if revision else "cmdb", **path)
            key = (a, relation, b, path.get("path_set"))
            if period.start != batch.start or period.stop != batch.stop:
                key += (period.start, period.stop)
            batch.emit(host, key, observed, topology_binding=binding)

        for pod, period, revision in pods.entries("pod"):
            meta = pod["metadata"]
            if pod["spec"].get("nodeName") != host or meta.get("labels", {}).get("job") != job:
                continue
            pod_id = identity("pod", cluster, token(meta["uid"]), 1)
            emit(pod_id, "runs_on", machine, period, revision)
            for container in pod["status"]["containerStatuses"]:
                runtime, sep, instance = container["containerID"].partition("://")
                require(sep and token(runtime) and token(instance), "invalid container identity")
                emit(identity("container", host, digest(boot, runtime, instance),
                              number(container["restartCount"], 0) + 1), "part_of", pod_id,
                     period.narrow(container), revision)
        _paths(cmdb, machine, generation, host, cluster, emit)
        batch.events.sort(key=lambda e: e["id"]["source_instance"])
        result = batch.result()
        if manifest:
            return dict(version=1, snapshotHash=batch.snapshot, batchId=result["batch_id"], nextCursor=None,
                        payloads=["topology_binding"], complete=True, missingReasons=[], events=len(batch.events),
                        pages=dict(kubernetes=pods.pages, cmdb=cmdb.pages),
                        revisions=dict(kubernetes=pods.revision, cmdb=cmdb.revision),
                        validFromNs=str(batch.start), validUntilNs=str(batch.stop), observedAtNs=str(batch.observed))
        return result
    except (KeyError, TypeError, AttributeError) as exc:
        raise InvalidCapture("invalid inventory") from exc


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for flag in ("job", "host", "cluster"):
        parser.add_argument("--" + flag, required=True)
    parser.add_argument("--manifest", action="store_true")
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
