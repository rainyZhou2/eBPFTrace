#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Check raw SDK records against one immutable, paginated Query export."""
import argparse
import base64
import json
import os
from pathlib import Path
import stat
import sys

if __package__:
    from .probe import MOUNTS, check_hca, require, token
else:
    from probe import MOUNTS, check_hca, require, token


def integer(value, minimum=1):
    if isinstance(value, str) and len(value) <= 20 and value.isascii() and value.isdecimal():
        value = int(value)
    require(type(value) is int and minimum <= value < 1 << 64, "invalid integer")
    return value


def ref(value):
    source = value["source_instance"]
    require(isinstance(source, str) and 0 < len(source) <= 256, "missing source")
    return source, integer(value["sequence"])


def identity(resource):
    require(resource.get("partial", False) is False, "unstable resource")
    return (resource["kind"], resource["scope"], integer(resource["generation"]),
            base64.b64decode(resource["opaque_id"], validate=True).decode())


def unique(values):
    result = dict(values)
    require(len(values) == len(result), "duplicate JSON key")
    return result


def parse(data):
    return json.loads(data, object_pairs_hook=unique, parse_constant=lambda _: require(False, "invalid constant"))


class Inputs:
    def __init__(self):
        self.remaining = 128 << 20

    def read(self, path, limit=16 << 20):
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, "rb") as source:
            before = os.fstat(fd)
            require(stat.S_ISREG(before.st_mode) and 0 < before.st_size <= min(limit, self.remaining),
                    "invalid or oversized input")
            data = source.read(before.st_size + 1)
            require(len(data) == before.st_size and before.st_ctime_ns == os.fstat(fd).st_ctime_ns,
                    "input changed while reading")
            self.remaining -= len(data)
            return data

    def graph(self, folder, job):
        report = parse(self.read(folder / "report.json"))
        coverage = report["coverage"]
        require(report["job_id"] == job and report["status"] == "COMPLETE" and report["truncated"] is False
                and not report.get("wait_cycles") and integer(coverage["rejected_events"], 0) == 0
                and integer(coverage["accepted_events"]) and report["snapshot_ref"], "incomplete Query report")
        edges = set()
        offset = 0
        for index in range(40):
            page = parse(self.read(folder / f"edges{index}.json"))
            require(all(page[k] == report[k] for k in ("graph_revision", "snapshot_ref", "status", "truncated"))
                    and len(page["edges"]) <= 500, "incomplete graph or revision changed")
            for row in page["edges"]:
                if row["grade"] == "SEMANTIC":
                    edges.add((ref(row["prerequisite"]), ref(row["dependent"]), row["relation"]))
            offset += len(page["edges"])
            if page["next_offset"] is None:
                return ref(report["target"]), integer(report["graph_revision"]), edges
            require(page["edges"] and integer(page["next_offset"]) == offset, "missing graph page")
        raise ValueError("too many graph pages")

    def events(self, files, job):
        result = {}
        for path in files:
            for raw in self.read(path, 64 << 20).splitlines():
                require(0 < len(raw) <= 8 << 20, "invalid JSONL record size")
                doc = parse(raw)
                rows = doc["events"] if "batch_id" in doc else [doc]
                require(0 < len(rows) <= 4096, "invalid event batch")
                for event in rows:
                    key = ref(event["id"])
                    require(len(result) < 131072 and key not in result and event["job_id"] == job
                            and not event.get("gap") and len(event.get("resources", [])) <= 32,
                            "conflicting, excessive or incomplete raw events")
                    result[key] = event
        return result


def intervals(job, mode, pairs):
    result = {}
    for first, last in pairs:
        require(first["version"] == 1 and first["status"] == "PROBED" and first["job"] == job
                and first["mode"] == mode and all(first[k] == last[k] for k in
                ("version", "mode", "status", "host", "job", "boot", "device")), "inconsistent hardware inventory")
        host, boot = token(first["host"]), token(first["boot"])
        device = first["device"]
        if mode == "rdma":
            check_hca(device)
        else:
            require(device["fstype"] in MOUNTS and device["gpus"], "3FS and CUDA required")
        require(host not in result and all(row[0]["boot"] != boot for row in result.values())
                and integer(first["begin_ns"]) <= integer(first["end_ns"]) < integer(last["begin_ns"])
                <= integer(last["end_ns"]), "ambiguous endpoint or time interval")
        result[host] = first, last
    require(len(result) == (2 if mode == "rdma" else 1), "wrong endpoint count")
    return result


def stamp(event, endpoints):
    first, last = endpoints[event["host_id"]]
    t = event["stamp"]
    when = integer(t["normalized_ns"])
    error = integer(t.get("uncertainty_ns", 0), 0)
    require(t["domain"] == "unix" and integer(t["calibration_epoch"]) and
            integer(first["end_ns"]) <= when - error <= when + error <= integer(last["begin_ns"]),
            "event outside hardware observation")
    return when


def one(rows):
    it = iter(rows)
    item = next(it, None)
    require(item is not None and next(it, None) is None, "missing or ambiguous evidence")
    return item


def check_local(events, endpoints, endpoint, expected, receiving):
    kind, host, lifetime, raw = identity(endpoint)
    instance, port, qp = parse(raw)
    first, last = endpoints[host]
    device = first["device"]
    counter = "rcv" if receiving else "xmit"
    require(kind == "rdma_qp" and integer(port) == device["port"] and integer(qp)
            and integer(last["counters"][counter], 0) > integer(first["counters"][counter], 0),
            "RDMA endpoint or traffic missing")
    sequence = []
    for key, event in events.items():
        if key[0] != instance or event["provider"] != "etrace-rdma":
            continue
        marker = one(identity(r) for r in event["resources"] if r["kind"] == "rdma_wr")
        owner, nic, p, number, epoch, rx = parse(marker[3])
        if marker[2] != expected or rx is not receiving:
            continue
        require(event["host_id"] == marker[1] == host and (owner, nic, p, number, epoch) ==
                (instance, device["name"], port, qp, lifetime) and event["rdma"]["outcome"] == "SATISFIED",
                "wrong QP or failed WR")
        sequence.append((key[1], event["rdma"]["action"], stamp(event, endpoints), marker))
    sequence.sort()
    require([row[1] for row in sequence] == ["POST", "COMPLETION", "WAITER_RESUME"]
            and sequence[0][2] <= sequence[1][2] <= sequence[2][2], "missing or unordered local WR evidence")
    return sequence


def rdma(events, target, edges, endpoints):
    consume = events[target]
    part = consume["transfer_segment"]
    visible = events[ref(part["previous"])]
    post = events[ref(visible["transfer_segment"]["previous"])]
    source, dest = post["host_id"], consume["host_id"]
    require(source != dest and part["src"]["scope"] == source and part["dst"]["scope"] == dest
            and part["direction"] == "initiator_to_peer", "invalid direction")
    expected = {"SEND": "recv_cqe", "WRITE_IMM": "immediate_cqe"}[part["operation"]]
    require(integer(part["bytes"]) and integer(part["connection_epoch"]) and integer(part["wr_generation"]),
            "missing WR identity")
    for field in ("channel", "segment", "wr_id"):
        integer(part[field], 0)
    fields = ("transfer_id", "connection_epoch", "src", "dst", "channel", "segment", "bytes", "direction",
              "operation", "wr_id", "wr_generation")
    previous = None
    for event, host, stage, proof in ((post, source, "LOCAL_POST", "posted"), (visible, dest, "REMOTE_VISIBLE", expected),
                                      (consume, dest, "REMOTE_CONSUME", "consumed")):
        current = event["transfer_segment"]
        handle = one(identity(r) for r in event["resources"] if r["kind"] == "rdma_transfer")
        endpoint = part["src"] if host == source else part["dst"]
        owner = parse(identity(endpoint)[3])[0]
        require(handle[1:] == (event["job_id"], integer(part["connection_epoch"]), token(part["transfer_id"]))
                and all(current[k] == part[k] for k in fields) and current["transport"] == "RDMA"
                and current["exclusive_cq"] is True and current["signaled"] is True
                and current["stage"] == stage and current["proof"] == proof and current["outcome"] == "SATISFIED"
                and ref(event["id"])[0] == "transport-" + owner
                and event["host_id"] == host and event["provider"] == "etrace-transport", "inconsistent RDMA stage")
        if previous is not None:
            require((previous, ref(event["id"]), "RELATION_TRANSFER_PAIR") in edges, "missing semantic transfer edge")
        previous = ref(event["id"])
    recv = one(identity(r) for r in consume["resources"] if r["kind"] == "rdma_wr")
    tx = check_local(events, endpoints, part["src"], integer(part["wr_generation"]), False)
    rx = check_local(events, endpoints, part["dst"], recv[2], True)
    require(rx[1][3] == recv and tx[0][2] == stamp(post, endpoints) and rx[1][2] == stamp(visible, endpoints)
            and rx[2][2] == stamp(consume, endpoints), "transfer and WR records disagree")
    return dict(bytes=integer(part["bytes"]), transfer_id=part["transfer_id"])


def check_launch(events, wait, target):
    submission, gpu = events[wait], events[target]
    markers = {r["kind"]: identity(r) for r in submission.get("resources", [])}
    require(set(markers) == {"cuda_external", "checkpoint_gpu", "checkpoint_process", "checkpoint_stream"}
            and len(submission["resources"]) == 4, "missing or ambiguous checkpoint markers")
    scope = gpu["execution_scope"]
    host = gpu["host_id"]
    stream = identity(scope["stream"])
    proc = identity(scope["process"])
    device = identity(scope["device"])
    boot = scope["host_boot_id"]
    pid = integer(scope["namespace_tgid"])
    ns = integer(scope["pid_namespace"])
    require(proc == ("process", host, proc[2], f"{boot}:{integer(scope['host_tgid'])}")
            and stream[:2] == ("cuda_stream", host)
            and markers["checkpoint_stream"][1:] == stream[1:]
            and markers["checkpoint_process"][1:] == (host, proc[2], f"{boot}:{pid}:{ns}")
            and markers["checkpoint_gpu"][1:] == (host, integer(submission["workload_phase"]["engine_epoch"]), device[3])
            and identity(scope["context"]) == ("cuda_context", host, 1, stream[3].rsplit(":", 1)[0]),
            "checkpoint and CUPTI scope disagree")
    token_id = markers["cuda_external"]
    matches = [key for key, event in events.items() for r in event.get("resources", [])
               if r["kind"] == "cuda_external" and identity(r) == token_id]
    require(len(matches) == 2 and set(matches) == {wait, target}
            and one(identity(r) for r in gpu["resources"] if r["kind"] == "cuda_external") == token_id,
            "ambiguous GPU launch token")


def threefs(events, target, edges, endpoints, placement, sources):
    sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "sdk/storage"))
    from storage_capture import assemble
    from etrace_storage import export

    require(placement["backend"] == "3fs" and 3 <= len(sources) <= 256, "native 3FS journals required")
    host = one(endpoints)
    boot = endpoints[host][0]["boot"]
    require(all(h == host and b == boot for role, h, b, _ in sources if role in ("client", "trainer")),
            "client and trainer inventory mismatch")
    capture = assemble(placement, sources)
    require(capture["join"]["status"] == "SATISFIED" and capture["join"]["begin_ns"] < capture["commit"]["at_ns"]
            and all("threefs" in service for service in capture["services"]), "missing actual 3FS binding or wait")
    scope = dict(job=placement["job"], cluster=placement["cluster"])
    native = {}
    for owner in {row[1] for row in sources}:
        require(export(capture, host=owner, manifest=True, **scope)["complete"] is True, "incomplete 3FS placement")
        for event in export(capture, host=owner, **scope)["events"]:
            key = ref(event["id"])
            require(key in events and events[key] == event, "3FS journal differs from exported SDK event")
            native[key] = event
    wait = one(k for k, event in native.items() if event.get("workload_phase", {}).get("phase") == "CHECKPOINT_WAIT")
    phase = native[wait]["workload_phase"]
    consume = ref(phase["boundary_ref"])
    require((consume, wait, "RELATION_WORKLOAD_CONSUME") in edges and native[consume]["storage_io"]["joined"],
            "no semantic training join")
    stamp(native[wait], endpoints)
    stamp(native[consume], endpoints)
    pending = [consume]
    verified = set()
    hits = 0
    while pending:
        key = pending.pop()
        if key in verified:
            continue
        verified.add(key)
        io = native[key]["storage_io"]
        require(io["outcome"] == "SATISFIED", "unsuccessful storage evidence")
        if io["phase"] == "DEVICE_SERVICE":
            require(io["actual_hit"] is True and io["require_topology"] is True, "unobserved target")
            hits += 1
            continue
        relation = {"REPLICA_ACK": "RELATION_STORAGE_REQUEST", "FLUSH_BARRIER": "RELATION_STORAGE_REQUEST",
                    "COMMIT": "RELATION_COMPLETION_ACK", "EC_DECODE": "RELATION_COMPLETION_ACK",
                    "CONSUME": "RELATION_WORKLOAD_CONSUME"}[io["phase"]]
        for accepted in io["accepted"]:
            require((ref(accepted), key, relation) in edges, "incomplete storage dependency")
            pending.append(ref(accepted))
    require(hits, "no verified 3FS service")
    if target == wait:
        return dict(device_services=hits, checkpoint_join=True, gpu_dependency=False)
    gpu = events[target]
    scope = gpu["execution_scope"]
    ident = identity(scope["device"])
    require(gpu["provider"] == "etrace-cupti" and gpu["activity"]["activity_kind"] == "cuda_kernel"
            and ident[0] == "gpu" and ident[1] == gpu["host_id"] == host and scope["host_boot_id"] == boot
            and ident[3] in endpoints[host][0]["device"]["gpus"]
            and stamp(gpu, endpoints) >= stamp(native[consume], endpoints), "missing post-join GPU kernel")
    require((wait, target, "EXECUTION_ORDER") in edges, "no direct semantic checkpoint-to-GPU dependency")
    check_launch(events, wait, target)
    return dict(device_services=hits, checkpoint_join=True, gpu_dependency=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["rdma", "3fs"])
    parser.add_argument("--job", required=True)
    parser.add_argument("--query", type=Path, required=True)
    parser.add_argument("--events", type=Path, action="append", required=True)
    parser.add_argument("--probe", type=Path, nargs=2, action="append", metavar=("BEFORE", "AFTER"), required=True)
    parser.add_argument("--placement", type=Path)
    parser.add_argument("--source", nargs=4, action="append", metavar=("ROLE", "HOST", "BOOT", "JOURNAL"))
    args = parser.parse_args()
    result = dict(mode=args.mode, hardware_accepted=False)
    try:
        inputs = Inputs()
        require(len(args.events) <= 64 and len(args.probe) <= 2, "input count exceeded")
        probes = [(parse(inputs.read(a, 65536)), parse(inputs.read(b, 65536))) for a, b in args.probe]
        endpoints = intervals(token(args.job), args.mode, probes)
        target, revision, edges = inputs.graph(args.query, args.job)
        events = inputs.events(args.events, args.job)
        if args.mode == "rdma":
            detail = rdma(events, target, edges, endpoints)
        else:
            require(args.placement and args.source, "missing placement or journals")
            placement = parse(inputs.read(args.placement, 32 << 20))
            require(placement["job"] == args.job, "foreign placement")
            detail = threefs(events, target, edges, endpoints, placement, args.source)
        result.update(status="EVIDENCE_VERIFIED", graph_revision=revision, **detail)
        if detail.get("gpu_dependency") is False:
            result.update(status="CHECKPOINT_ONLY")
    except (OSError, KeyError, ValueError, TypeError, IndexError, AttributeError, OverflowError, RecursionError) as error:
        reason = str(error) if type(error) is ValueError else "invalid or incomplete evidence"
        print(json.dumps(dict(result, status="UNVERIFIED", reason=reason)))
        return 1
    print(json.dumps(result, sort_keys=True))
    return 77 if result["status"] == "CHECKPOINT_ONLY" else 0


if __name__ == "__main__":
    sys.exit(main())
