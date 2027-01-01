# SPDX-License-Identifier: Apache-2.0
"""Convert a versioned offline storage capture on stdin into one scoped causality-push batch."""

import argparse
import json
import re
import sys

from _device import verify_physical
from _placement import Placement
from _records import Batch, InvalidCapture, canonical, digest, identity, number, outcome, require, token


def request_key(record):
    return token(record["request_id"]), number(record["attempt"])


def kernel_resources(join):
    binding, host = join["gpu_kernel"], join["host"]
    require(join["status"] == "SATISFIED" and all(re.fullmatch(r"[0-9a-f]{32}", token(binding[k]))
            and binding[k] != "0" * 32 for k in ("device", "session")), "invalid checkpoint GPU identity")
    boot = token(binding["boot"])
    require(re.fullmatch(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}", boot), "invalid trainer boot")
    pid = number(binding["pid"], 1, (1 << 32) - 1)
    ns = number(binding["pid_namespace"])
    context = number(binding["context"], 1, (1 << 32) - 1)
    stream = number(binding["stream"], 0, (1 << 32) - 2)
    external = number(binding["external"], 1, (1 << 64) - 1)
    return [identity("cuda_external", host, str(external), 1),
            identity("checkpoint_gpu", host, binding["device"], join["generation"]),
            identity("checkpoint_process", host, f"{boot}:{pid}:{ns}", binding["process_generation"]),
            identity("checkpoint_stream", host, f"{binding['session']}:{context}:{stream}",
                     binding["stream_generation"])]


def extent(record):
    begin = number(record["offset"], 0, (1 << 64) - 1)
    return begin, number(record["length"], 1, (1 << 64) - 1 - begin)


def same_content(a, b):
    keys = ("operation", "file_id", "file_generation", "bucket_token", "object_token", "version_id",
            "upload_id", "part_no")
    return all(a.get(k) == b.get(k) for k in keys)


def projections(service, requests):
    start, length = extent(service)
    completed = number(service.get("completed_length", length), 1, length)
    request = requests[request_key(service)]
    if "completed_length" in service:
        require(request["operation"] == "WRITE", "unexpected write length")
    if "merged" not in service:
        offset, size = extent(request)
        require(offset <= start and start + length <= offset + size, "unmapped physical I/O")
        yield dict(service, length=completed)
        return
    members = service["merged"]
    require(isinstance(members, list) and 2 <= len(members) <= 64 and token(service["physical_id"]),
            "missing merge identity")
    cursor, seen = start, set()
    for part in members:
        key = request_key(part)
        member = requests[key]
        pos, size = extent(member)
        require(key not in seen and cursor == pos and same_content(request, member)
                and number(member["issue_ns"]) <= service["issue_ns"], "invalid merge")
        seen.add(key)
        cursor += size
        if key == request_key(service):
            require(not (part.keys() - {"request_id", "attempt"}), "duplicate primary acknowledgement")
            child = dict(service)
        else:
            require(not (part.keys() - {"request_id", "attempt", "io_id", "ack_ns", "ack_status", "retry_of",
                                       "backoff_ns"}), "unsupported merged request evidence")
            child = {k: v for k, v in service.items() if k not in (
                "segments", "ack_ns", "ack_status", "retry_of", "backoff_ns", "controls", "context_digest")}
            child.update(part, io_id=token(part.get("io_id", digest("merge", service["io_id"], key))))
        child.pop("merged")
        covered = min(size, start + completed - pos)
        if covered > 0:
            yield dict(child, offset=pos, length=covered)
        else:
            require("ack_ns" not in child, "acknowledged an unwritten range")
    require(cursor == start + length and request_key(service) in seen, "incomplete merge")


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
        self.observations, physical = {}, {}
        require(len(self.requests) <= 16384 and len(capture["services"]) <= 16384, "request budget")
        verify_physical(capture["services"], self.requests, request_key, same_content)
        for service in capture["services"]:
            target = placement.devices[service["target"]]
            key = (target["host"], target["host_boot"], target["device"], target["device_generation"],
                   token(service.get("physical_id", service["io_id"])))
            require(key not in physical or (physical[key] and "bio_generation" in service), "duplicate physical I/O")
            physical[key] = "bio_generation" in service
            for child in projections(service, self.requests):
                name = token(child["io_id"])
                require(name not in self.observations and len(self.observations) < 16384,
                        "duplicate or excessive service list")
                self.observations[name] = child
        for service in self.observations.values():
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
        resource = identity("storage_request", b.job, request["request_id"], self.generation)
        physical = identity("storage_io", host, digest(d["host_boot"], token(s.get("physical_id", io_id))), d["device_generation"])
        role = identity("replica_role", host, token(s["role"]), d["target_generation"])
        resources = [disk, endpoint, resource, physical, role, *self.placement.resources(request, s, endpoint)]
        if "bio_generation" in s:
            resources.append(identity("storage_bio", host, s["physical_id"], s["bio_generation"]))
            if "page_lineage" in s:
                resources.append(identity("storage_pages", host, digest(s["page_lineage"]), d["device_generation"]))
        fields = dict(self.fields(request), actual_hit=True, device=disk, target=endpoint,
                      fragment_id=token(s["fragment"]))
        body = dict(fields, phase="DEVICE_SERVICE", outcome=outcome(s["status"]), end=b.stamp(finish))
        body.update(io_id=token(s.get("physical_id", io_id)), extents=[interval],
                    buffered=s.get("buffered", False))
        require(type(body["buffered"]) is bool and (not body["buffered"] or request["operation"] == "WRITE"),
                "invalid buffer state")
        if {"writeback_id", "dirty_ns", "writeback_ns"} & s.keys():
            require(body["buffered"] and all(k in s for k in ("writeback_id", "dirty_ns", "writeback_ns")),
                    "incomplete writeback evidence")
            dirty = number(s["dirty_ns"], request["issue_ns"], begin)
            number(s["writeback_ns"], dirty, begin)
            resources.append(identity("storage_writeback", host, digest(s["host_boot"], token(s["writeback_id"])),
                                      d["device_generation"]))
        require(("ack_ns" in s) == ("ack_status" in s) and ("retry_of" in s) == ("backoff_ns" in s),
                "incomplete service evidence")
        retry = {}
        if "retry_of" in s:
            previous, failed_ref = self.services[token(s["retry_of"])]
            backoff = number(s["backoff_ns"], 0)
            require(previous["status"] in ("TIMED_OUT", "ERROR", "CANCELLED")
                    and previous["request_id"] == s["request_id"] and previous["attempt"] + 1 == s["attempt"]
                    and same_content(self.requests[request_key(previous)], request)
                    and extent(self.requests[request_key(previous)]) == extent(request)
                    and previous["complete_ns"] + backoff <= request["issue_ns"], "invalid sequential retry")
            retry.update(retry_after=failed_ref, backoff_ns=str(backoff))
        if "service_ns" in s:
            dispatch = number(s["service_ns"], begin, finish)
            queue = dict(fields, phase="DEVICE_QUEUE", outcome="SATISFIED", end=b.stamp(dispatch),
                         io_id=body["io_id"], buffered=body["buffered"], **retry)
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
                        and part.get("writeback_id") == s.get("writeback_id")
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
        require(all(k in self.acks for k in selected), "missing delivery acknowledgement")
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
                    and all(proof[k] is True for k in ("complete", "equivalent"))
                    and type(proof["no_cancellation"]) is bool,
                    "unproven replica race")
            require(all(self.services[name][0]["status"] == self.services[name][0]["ack_status"] == "SATISFIED"
                        for name in names), "unsuccessful replica")
            gate = dict(complete=True, no_cancellation=proof["no_cancellation"], equivalent=True,
                        candidates=[self.acks[name] for name in names])
            if proof["no_cancellation"]:
                require(not {"winner_costs", "cancellation_barrier_ns"}.intersection(proof),
                        "unexpected cancellation costs")
            else:
                costs = proof["winner_costs"]
                barrier = number(proof["cancellation_barrier_ns"], 0)
                finish = max(s["ack_ns"] for s in services)
                require(isinstance(costs, dict) and set(costs) == observed and at - finish == barrier,
                        "incomplete cancellation measurements")
                measured = []
                for name in names:
                    ack = self.services[name][0]["ack_ns"]
                    cost = number(costs[name], 0)
                    require((name in selected or ack >= finish) and (ack != finish or cost == barrier),
                            "conflicting winning acknowledgement")
                    measured.append(dict(winner=self.acks[name], cancellation_ns=str(cost)))
                gate.update(cancellation_barrier_ns=str(barrier), winner_costs=measured)
            body["replay_gate"] = gate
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
        resources = {"resources": kernel_resources(join)} if "gpu_kernel" in join else {}
        b.emit(join["host"], "checkpoint_wait", begin, workload_phase=phase, **resources)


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
    delivery = parser.add_mutually_exclusive_group()
    delivery.add_argument("--agent-socket", help="Submit a capture from the pinned storage producer")
    delivery.add_argument("--manifest", action="store_true", help="print audit metadata instead of a fact batch")
    parser.add_argument("--topology-only", action="store_true", help="omit client, server and consumption evidence")
    args = parser.parse_args()
    try:
        limit = 32 << 20
        raw = sys.stdin.buffer.read(limit + 1)
        require(len(raw) <= limit, "capture exceeds input limit")
        capture = json.loads(raw, object_pairs_hook=unique_object)
        require("gpu_kernel" not in capture.get("join", {}), "checkpoint GPU binding requires a native journal")
        path = vars(args).pop("agent_socket")
        result = export(capture, **vars(args))
        if path is not None:
            from etrace_storage_agent import submit
            result = submit(path, result)
        print(canonical(result))
    except (OSError, ImportError):
        parser.error("agent submission unavailable")
    except (ValueError, KeyError, TypeError, AttributeError, OverflowError, IndexError, RecursionError) as exc:
        message = str(exc) if isinstance(exc, InvalidCapture) else "invalid capture structure"
        parser.error(message)


if __name__ == "__main__":
    main()
