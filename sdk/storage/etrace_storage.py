# SPDX-License-Identifier: Apache-2.0
"""Convert a versioned offline storage capture on stdin into one scoped causality-push batch."""

import argparse
import json
import re
import sys

from _placement import Placement
from _records import Batch, InvalidCapture, canonical, digest, identity, number, outcome, require, token


def request_key(record):
    return token(record["request_id"]), number(record["attempt"])


def extent(record):
    begin = number(record["offset"], 0, (1 << 64) - 1)
    return begin, number(record["length"], 1, (1 << 64) - 1 - begin)


class Trace:
    def __init__(self, batch, placement, capture):
        self.batch, self.placement = batch, placement
        self.checkpoint = c = capture["checkpoint"]
        self.generation = number(c["generation"])
        self.shard = identity("checkpoint_shard", batch.job, c["shard"], self.generation)
        self.future = identity("checkpoint_future", batch.job, c["future_id"], self.generation)
        self.requests, self.services, self.acks = {}, {}, {}
        for request in capture["requests"]:
            key = request_key(request)
            require(key not in self.requests, "duplicate client attempt")
            self.requests[key] = request
        self.observations = {token(s["io_id"]): s for s in capture["services"]}
        require(len(self.observations) == len(capture["services"]) <= 16384, "duplicate or excessive service list")
        for service in capture["services"]:
            self.service(service)
        if "commit" in capture:
            self.commit(capture["commit"], capture.get("join"))
        else:
            require("join" not in capture, "missing commit")

    def fields(self, request):
        b, c = self.batch, self.checkpoint
        request_id, attempt = request_key(request)
        start, length = extent(request)
        require(request["operation"] in ("READ", "WRITE"), "unknown operation")
        result = dict(request_id=request_id, attempt=str(attempt), operation=request["operation"],
                      offset=str(start), length=str(length), checkpoint_id=token(c["id"]),
                      commit_generation=str(self.generation), shard_id=token(c["shard"]),
                      future_id=token(c["future_id"]), cluster=b.cluster, placement_version=self.placement.version,
                      valid_from_ns=str(b.start), valid_until_ns=str(b.stop), snapshot_ref=b.snapshot,
                      require_topology=True)
        if self.placement.backend == "object":
            for name in ("bucket_token", "object_token", "version_id"):
                result[name] = token(request[name])
            if "upload_id" in request:
                result.update(upload_id=token(request["upload_id"]), part_no=number(request["part_no"], 1, 10000))
            else:
                require("part_no" not in request, "missing upload")
        return result

    def controls(self, service):
        signature = token(service["context_digest"])
        require(re.fullmatch("[a-f0-9]{64}", signature), "invalid control context")
        result = dict(context_digest=signature)
        if "controls" not in service:
            return result
        controls = service["controls"]
        require(type(controls["independent"]) is bool, "missing independence assessment")
        result["independent"] = controls["independent"]
        seen = {service["io_id"]}
        for role in ("before", "local", "peer", "healthy_device"):
            name = token(controls[role])
            other = self.observations[name]
            require(name not in seen and other["context_digest"] == signature, "invalid control identity")
            seen.add(name)
            host, _, _ = self.placement.endpoints(other["target"])
            source = digest("storage-v1", self.batch.cluster, self.batch.job, host, self.batch.capture,
                            ("service", name))
            result[role] = dict(source_instance="storage-" + source, sequence="1")
        return result

    def service(self, s):
        b = self.batch
        request = self.requests[request_key(s)]
        io_id, target = token(s["io_id"]), token(s["target"])
        require(io_id not in self.services and s["actual_hit"] is True, "missing or duplicate physical I/O")
        host, endpoint, disk = self.placement.endpoints(target)
        d = self.placement.devices[target]
        require(token(s["device"]) == d["device"] and number(s["device_generation"]) == d["device_generation"]
                and token(s["host_boot"]) == d["host_boot"], "device changed")
        begin = number(s["issue_ns"], number(request["issue_ns"]))
        finish = number(s["complete_ns"], begin)
        require(b.start <= begin - b.clock_error and finish + b.clock_error < b.stop,
                "I/O outside placement lifetime")
        offset, length = extent(s)
        start, count = extent(request)
        left, right = max(offset, start), min(offset + length, start + count)
        require(left < right, "disjoint I/O")
        interval = dict(request_id=request["request_id"], attempt=str(request["attempt"]),
                        offset=str(left), length=str(right - left))
        if "merged" in s:
            require(1 < len(s["merged"]) <= 64 and "physical_id" in s, "missing merge identity")
            cursor, seen = offset, set()
            for part in s["merged"]:
                key = request_key(part)
                r = self.requests[key]
                pos, size = extent(r)
                require(key not in seen and cursor == pos and r["operation"] == request["operation"]
                        and r["issue_ns"] <= begin, "invalid merge")
                cursor += size
                seen.add(key)
            require(cursor == offset + length and request_key(s) in seen, "incomplete merge")
        resource = identity("storage_request", b.job, request["request_id"], self.generation)
        physical = identity("storage_io", host, digest(d["host_boot"], token(s.get("physical_id", io_id))), d["device_generation"])
        role = identity("replica_role", host, token(s["role"]), d["target_generation"])
        resources = [disk, endpoint, resource, physical, role, *self.placement.resources(request, s, endpoint)]
        fields = dict(self.fields(request), actual_hit=True, device=disk, target=endpoint,
                      fragment_id=token(s["fragment"]))
        body = dict(fields, phase="DEVICE_SERVICE", outcome=outcome(s["status"]), end=b.stamp(finish))
        body.update(io_id=token(s.get("physical_id", io_id)), extents=[interval],
                    buffered=s.get("buffered", False))
        require(type(body["buffered"]) is bool, "invalid buffer state")
        retry = {}
        if "retry_of" in s:
            previous, failed_ref = self.services[token(s["retry_of"])]
            backoff = number(s["backoff_ns"], 0)
            require(previous["status"] in ("TIMED_OUT", "ERROR", "CANCELLED")
                    and previous["request_id"] == s["request_id"] and previous["attempt"] + 1 == s["attempt"]
                    and previous["complete_ns"] + backoff <= request["issue_ns"], "invalid sequential retry")
            retry.update(retry_after=failed_ref, backoff_ns=str(backoff))
        if "service_ns" in s:
            dispatch = number(s["service_ns"], begin, finish)
            queue = dict(fields, phase="DEVICE_QUEUE", outcome="SATISFIED", end=b.stamp(dispatch),
                         io_id=body["io_id"], **retry)
            body["accepted"] = [b.emit(host, ("queue", io_id), begin, resources=resources, storage_io=queue)]
            begin = dispatch
        else:
            body.update(retry)
        if "controls" in s or "context_digest" in s:
            body["controls"] = self.controls(s)
        service = b.emit(host, ("service", io_id), begin, resources=resources, storage_io=body)
        self.services[io_id] = s, service
        if "ack_ns" in s:
            at = number(s["ack_ns"], finish)
            require(at + b.clock_error < b.stop, "acknowledgement outside placement")
            names = s.get("segments", [io_id])
            require(isinstance(names, list) and 1 <= len(names) <= 64 and io_id in names
                    and len(set(names)) == len(names), "invalid split")
            spans = []
            seen = set()
            for name in names:
                part, ref = self.services[token(name)]
                physical_id = token(part.get("physical_id", name))
                require(request_key(part) == request_key(s) and part["target"] == target
                        and part["fragment"] == s["fragment"] and part["complete_ns"] <= at
                        and part.get("buffered", False) == body["buffered"] and physical_id not in seen
                        and (part["status"] == "SATISFIED" or s["ack_status"] != "SATISFIED"),
                        "unrelated segment")
                seen.add(physical_id)
                pos, size = extent(part)
                spans.append((max(start, pos), min(start + count, pos + size), ref))
            cursor, accepted = start, []
            for pos, stop, ref in sorted(spans, key=lambda entry: entry[0]):
                require(cursor == pos and stop > pos, "partial or overlapping I/O")
                accepted.append(ref)
                cursor = stop
            require(cursor == start + count, "partial or disjoint I/O")
            if body["buffered"]:
                require(request["operation"] == "WRITE" and s["durable"] is True, "missing durability")
                start_flush = number(s["flush_start_ns"], max(self.services[n][0]["complete_ns"] for n in names), at)
                stop_flush = number(s["flush_end_ns"], start_flush, at)
                flush = dict(fields, phase="FLUSH_BARRIER", outcome="SATISFIED", end=b.stamp(stop_flush),
                             accepted=accepted, durable=True, buffered=True)
                accepted = [b.emit(host, ("flush", io_id), start_flush, resources=resources, storage_io=flush)]
            ack = dict(fields, phase="REPLICA_ACK", outcome=outcome(s["ack_status"]), accepted=accepted,
                       buffered=body["buffered"])
            ref = b.emit(host, ("ack", io_id), at, resources=resources + [self.shard], storage_io=ack)
            self.acks[io_id] = ref

    def commit(self, commit, join):
        b = self.batch
        required = number(commit["required"], 1, 64)
        selected = [token(k) for k in commit["accepted"]]
        mode = commit["predicate"]
        require(required == len(set(selected)) == len(selected) and mode in ("ANY", "ALL", "QUORUM")
                and (mode != "ANY" or required == 1), "invalid confirmation set")
        services = [self.services[k][0] for k in selected]
        require(all(s["status"] == s["ack_status"] == "SATISFIED" for s in services), "failed delivery")
        at = number(commit["at_ns"], max(s["ack_ns"] for s in services))
        requests = [self.requests[request_key(s)] for s in services]
        multipart = "upload_id" in requests[0]
        if multipart:
            request = self.multipart(commit, requests, mode)
        else:
            request = self.requests[request_key(commit)]
            require(all(r == request for r in requests) and len({s["target"] for s in services}) == required,
                    "unrelated or duplicate replica")
        if mode == "QUORUM":
            require(len({s["fragment"] for s in services}) == required, "duplicate EC fragment")
            if request["operation"] == "READ":
                number(commit["decode_ns"], max(s["ack_ns"] for s in services), at)
        fields = self.fields(request)
        if multipart:
            del fields["part_no"]
        body = dict(fields, phase="COMMIT", outcome=outcome(commit["status"]), acknowledgement=mode,
                    required=required, accepted=[self.acks[k] for k in selected])
        if "replay_gate" in commit:
            proof = commit["replay_gate"]
            names = [token(name) for name in proof["candidates"]]
            observed = {name for name, (s, _) in self.services.items() if request_key(s) == request_key(request)}
            require(mode in ("ANY", "QUORUM") and not multipart and len(names) <= 64
                    and len(set(names)) == len(names) and set(names) == observed and set(selected) <= observed
                    and all(proof[k] is True for k in ("complete", "no_cancellation", "equivalent")),
                    "unproven replica race")
            require(all(self.services[name][0]["status"] == self.services[name][0]["ack_status"] == "SATISFIED"
                        for name in names), "unsuccessful replica")
            body["replay_gate"] = dict(complete=True, no_cancellation=True, equivalent=True,
                                       candidates=[self.acks[name] for name in names])
        if "decode_start_ns" in commit:
            require(mode == "QUORUM" and request["operation"] == "READ", "invalid decoder")
            start = number(commit["decode_start_ns"], max(s["ack_ns"] for s in services), commit["decode_ns"])
            decode = dict(body, phase="EC_DECODE", end=b.stamp(commit["decode_ns"]))
            ref = b.emit(commit["host"], "decode", start, resources=[self.shard], storage_io=decode)
            body.update(accepted=[ref], required=1, acknowledgement="ALL")
            body.pop("replay_gate", None)
        ref = b.emit(commit["host"], "commit", at, resources=[self.shard, self.future], storage_io=body)
        if join is not None:
            self.join(commit, join, fields, ref)

    def multipart(self, commit, requests, mode):
        require(mode == "ALL" and commit["complete_status"] == "SATISFIED"
                and commit["metadata_status"] == "SATISFIED", "incomplete multipart upload")
        offset, length = extent(commit)
        cursor = offset
        parts = set()
        for request in sorted(requests, key=lambda r: r["part_no"]):
            require(request["part_no"] not in parts and request["operation"] == "WRITE"
                    and request["offset"] == cursor and all(request[key] == commit[key] for key in
                        ("upload_id", "bucket_token", "object_token", "version_id")), "inconsistent upload")
            parts.add(request["part_no"])
            cursor += request["length"]
        require(cursor == offset + length, "missing upload range")
        return dict(requests[0], offset=offset, length=length, request_id=commit["request_id"],
                    attempt=commit["attempt"])

    def join(self, commit, join, fields, ref):
        b, c = self.batch, self.checkpoint
        begin = number(join["begin_ns"])
        end = number(join["end_ns"], begin)
        require(join["future_id"] == c["future_id"] and number(join["generation"]) == self.generation
                and (join["status"] != "SATISFIED" or
                     (commit["status"] == "SATISFIED" and commit["at_ns"] <= end)), "future mismatch")
        body = dict(fields, phase="CONSUME", outcome=outcome(join["status"]), accepted=[ref],
                    joined=join["status"] == "SATISFIED", join_begin=b.stamp(begin))
        consumed = b.emit(join["host"], "consume", end, resources=[self.future], storage_io=body)
        phase = dict(workload_kind="training", run_key=b.job, unit_key=digest(c["id"], c["shard"], self.generation),
                     phase="CHECKPOINT_WAIT", attempt=str(number(c["job_attempt"])), end=b.stamp(end),
                     result=join["status"], boundary_ref=consumed, measurement_scope="training",
                     engine_version="storage-v1", engine_epoch=str(self.generation),
                     rank=number(c["rank"], 0, (1 << 32) - 1), global_step=str(number(c["step"], 0)))
        b.emit(join["host"], "checkpoint_wait", begin, workload_phase=phase)


def export(capture, *, job, host, cluster, topology_only=False, manifest=False):
    batch = Batch(capture, job, host, cluster)
    placement = Placement(batch, capture)
    if not topology_only:
        if "checkpoint" in capture:
            Trace(batch, placement, capture)
        else:
            require(not any(k in capture for k in ("requests", "services", "commit", "join")), "missing checkpoint")
    result = batch.result()
    if manifest:
        return dict(version=1, clusterId=batch.cluster, job=job, host=host, snapshotHash=batch.snapshot,
                    observedAtNs=str(batch.observed), policyHash=batch.policy, complete=not placement.reasons,
                    missingReasons=placement.reasons, nextOffset=None, pages=len(capture.get("history_pages", [])),
                    history=placement.history, validFromNs=str(batch.start), validUntilNs=str(batch.stop),
                    batchId=result["batch_id"], events=len(batch.events), generation=str(batch.generation),
                    payloads=sorted({name for name in ("topology_binding", "storage_io", "workload_phase")
                                     if any(name in event for event in batch.events)}))
    return result


def unique_object(items):
    result = dict(items)
    require(len(result) == len(items), "duplicate field")
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for field in ("job", "host", "cluster"):
        parser.add_argument("--" + field, required=True)
    parser.add_argument("--manifest", action="store_true", help="print audit metadata instead of a fact batch")
    parser.add_argument("--topology-only", action="store_true", help="omit client, server and consumption evidence")
    args = parser.parse_args()
    try:
        limit = 32 << 20
        raw = sys.stdin.buffer.read(limit + 1)
        require(len(raw) <= limit, "capture exceeds input limit")
        capture = json.loads(raw, object_pairs_hook=unique_object)
        print(canonical(export(capture, **vars(args))))
    except (ValueError, KeyError, TypeError, AttributeError, OverflowError, IndexError, RecursionError) as exc:
        message = str(exc) if isinstance(exc, InvalidCapture) else "invalid capture structure"
        parser.error(message)


if __name__ == "__main__":
    main()
