# SPDX-License-Identifier: Apache-2.0
"""Validate native storage journals and export the existing authorized host-scoped FactBatch."""

import argparse
import json
import os
from pathlib import Path
import stat
import sys
import zlib

from _device import Callbacks, KINDS
from _records import InvalidCapture, canonical, number, outcome, require, token
from etrace_storage import export, unique_object


MAX_BYTES = 32 << 20
MAX_LINE = 16384
ROLES = {
    "client": {"3FS", "OBJECT", "COMMIT", "MULTIPART", "S3_RETRY"},
    "server": KINDS | {"MINIO_BIND", "ISSUE", "MERGE", "DISPATCH", "COMPLETE", "DURABLE", "ACK",
               "COMPLETE_WRITE", "WRITEBACK", "MERGED_ACK", "3FS_BIND"},
    "trainer": {"CHECKPOINT", "JOIN", "GPU_KERNEL"},
}


def integer(text, minimum=1, maximum=(1 << 63) - 1):
    require(text.isascii() and text.isdecimal() and len(text) <= 20, "invalid journal integer")
    return number(int(text), minimum, maximum)


def _journal(path, scope, remaining):
    require(not path.name.endswith(".pending"), "unsealed journal")
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(fd)
        require(stat.S_ISREG(info.st_mode) and info.st_uid == os.geteuid() and not info.st_mode & 0o077
                and info.st_nlink == 1 and 0 < info.st_size <= remaining[0], "untrusted journal")
        crc = 0
        for index in range(65538):
            line = stream.readline(MAX_LINE + 1)
            remaining[0] -= len(line)
            require(remaining[0] >= 0 and line.endswith(b"\n") and len(line) <= MAX_LINE, "missing or oversized record")
            fields = line[:-1].decode("ascii").split("\t")
            for value in fields:
                if value:
                    token(value)
            if not index:
                require(fields == ["ETRACE_STORAGE_1", *scope], "journal scope mismatch")
            elif fields[0] == "SEAL":
                require(len(fields) == 3 and integer(fields[1]) == index - 1 and integer(fields[2], 0) == crc
                        and not stream.read(1), "invalid journal seal")
                return
            else:
                require(fields[0] in ROLES[scope[-1]], "unauthorized storage event")
                yield fields[0], fields[1:]
            crc = zlib.crc32(line, crc)
    raise InvalidCapture("journal count exceeded")


def _object(values, endpoint, multipart=False):
    scope, bucket, obj, version, upload, part = values
    require(token(scope) == endpoint, "endpoint mismatch")
    record = dict(bucket_token=token(bucket), object_token=token(obj), version_id=token(version))
    require(version.lower() != "null", "object version required")
    if upload:
        record["upload_id"] = token(upload)
        if multipart:
            require(part == "0", "multipart commit cannot carry part")
        else:
            record["part_no"] = integer(part, 1, 10000)
    else:
        require(not multipart and part == "0", "invalid multipart identity")
    return record


def _request(kind, row, base):
    backend = base["backend"]
    rid, attempt, operation, offset, length, issue, *identity = row
    require(operation in ("WRITE", "READ"), "unknown operation")
    request = dict(request_id=token(rid), attempt=integer(attempt), operation=operation, offset=integer(offset, 0),
                   length=integer(length), issue_ns=integer(issue))
    if kind == "3FS":
        require(backend == "3fs", "3FS backend mismatch")
        file, generation, chunk, table, revision, chain, version = identity
        request.update(file_id=token(file), file_generation=integer(generation), chunk_id=token(chunk),
                       table_id=token(table), table_version=token(revision), chain_id=token(chain),
                       chain_version=token(version))
    else:
        require(backend == "object", "object backend mismatch")
        if len(identity) == 7:
            request["wire_request_id"] = token(identity.pop())
        request.update(_object(identity, base["endpoint_scope"]))
    return request


def _commit(kind, row, host, base):
    fields = {}
    if kind == "MULTIPART":
        require(base["backend"] == "object", "multipart backend mismatch")
        fields = _object(row[:6], base["endpoint_scope"], multipart=True)
        offset, length, complete, metadata = row[6:10]
        fields.update(offset=integer(offset, 0), length=integer(length), complete_status=outcome(complete),
                      metadata_status=outcome(metadata))
        row = row[10:]
    rid, attempt, at, status, predicate, required, start, end, *accepted = row
    require(1 <= len(accepted) <= 64, "invalid winner count")
    if start != "0" or end != "0":
        fields.update(decode_start_ns=integer(start), decode_ns=integer(end))
    return dict(host=host, request_id=token(rid), attempt=integer(attempt), at_ns=integer(at),
                status=outcome(status), predicate=predicate, required=integer(required), accepted=accepted, **fields)


class _ServiceLog:
    def __init__(self, base):
        self.targets = {token(t["id"]): t for t in base["targets"]}
        self.backend = base["backend"]
        self.cluster = base["cluster"]
        self.endpoint = base.get("endpoint_scope")
        self.rows = {}

    def issue(self, row, host, boot):
        (rid, attempt, io, target, device, target_generation, generation, role, fragment, offset, length, issue,
         buffered, retry, backoff, physical, *obj) = row
        require(io not in self.rows and len(self.rows) < 16384 and buffered in ("0", "1"), "invalid physical I/O")
        require(target in self.targets and self.targets[target]["host"] == host
                and self.targets[target]["target_generation"] == integer(target_generation)
                and self.targets[target]["host_boot"] == boot, "server host mismatch")
        fields = dict(request_id=token(rid), attempt=integer(attempt), io_id=token(io), target=token(target),
                      device=token(device), device_generation=integer(generation), role=token(role),
                      fragment=token(fragment), offset=integer(offset, 0), length=integer(length),
                      issue_ns=integer(issue), host_boot=boot, buffered=buffered == "1", actual_hit=True)
        if physical:
            fields["physical_id"] = token(physical)
        if retry:
            fields.update(retry_of=token(retry), backoff_ns=integer(backoff, 0))
        else:
            require(backoff == "0", "unbound backoff")
        if self.backend == "object":
            if len(obj) == 7:
                fields["operation"] = obj.pop()
                require(fields["operation"] in ("READ", "WRITE"), "unknown server operation")
            fields.update(_object(obj, self.endpoint))
        else:
            require(not obj, "unexpected object evidence")
        self.rows[io] = fields

    def progress(self, kind, row, host, boot):
        if kind == "ISSUE":
            return self.issue(row, host, boot)
        io, *values = row
        service = self.rows.get(io)
        require(service and service["host_boot"] == boot and self.targets[service["target"]]["host"] == host
                and ("ack_ns" not in service or kind == "MERGED_ACK"), "unbound or retired I/O")
        if kind == "3FS_BIND":
            cluster, node, chunk, chain, version, op, offset, length = values
            require(self.backend == "3fs" and self.cluster == cluster and "threefs" not in service
                    and "complete_ns" not in service and self.targets[service["target"]]["nodeId"] == node,
                    "foreign 3FS observation")
            service["threefs"] = dict(operation=op, offset=integer(offset, 0), length=integer(length),
                                      chunk_id=token(chunk), chain_id=token(chain), chain_version=token(version))
        elif kind == "MERGE":
            require("physical_id" in service and "merged" not in service and "complete_ns" not in service
                    and 4 <= len(values) <= 128 and len(values) % 2 == 0, "invalid merge mapping")
            service["merged"] = [dict(request_id=token(values[i]), attempt=integer(values[i + 1]))
                                 for i in range(0, len(values), 2)]
        elif kind == "DISPATCH":
            at, = values
            require("complete_ns" not in service and "service_ns" not in service, "conflicting dispatch")
            service["service_ns"] = integer(at, service["issue_ns"])
        elif kind == "WRITEBACK":
            name, dirty, issued = values
            require(service["buffered"] and "writeback_id" not in service and "complete_ns" not in service,
                    "invalid writeback")
            service.update(writeback_id=token(name), dirty_ns=integer(dirty),
                           writeback_ns=integer(issued, integer(dirty), service["issue_ns"]))
        elif kind in ("COMPLETE", "COMPLETE_WRITE"):
            if kind == "COMPLETE_WRITE":
                at, status, written = values
                service["completed_length"] = integer(written, 1, service["length"])
            else:
                at, status = values
            require("complete_ns" not in service, "duplicate completion")
            service.update(status=outcome(status), complete_ns=integer(at, service.get("service_ns", service["issue_ns"])))
        elif kind == "MERGED_ACK":
            request, attempt, alias, at, status = values
            ref = dict(request_id=token(request), attempt=integer(attempt))
            require("complete_ns" in service and (not service["buffered"] or service.get("durable"))
                    and ref in service.get("merged", []), "unbound merged acknowledgement")
            member = service["merged"][service["merged"].index(ref)]
            member.update(io_id=token(alias), ack_ns=integer(at, service["complete_ns"]), ack_status=outcome(status))
        elif kind == "DURABLE":
            first, last = values
            require(service["buffered"] and service.get("status") == "SATISFIED" and "durable" not in service,
                    "invalid durability barrier")
            first = integer(first, service["complete_ns"])
            service.update(durable=True, flush_start_ns=first, flush_end_ns=integer(last, first))
        else:
            at, status, *segments = values
            require("complete_ns" in service and (not service["buffered"] or service.get("durable")),
                    "ack without completion or durability")
            if segments:
                require(len(segments) <= 64, "segment count exceeded")
                service["segments"] = segments
            service.update(ack_status=outcome(status), ack_ns=integer(at, service["complete_ns"]))


def assemble(base, sources):
    """The authorized source list supplies independent (role, host, boot, journal path) bindings."""
    require(1 <= len(sources) <= 256 and not {"requests", "services", "checkpoint", "commit", "join"} & base.keys(),
            "invalid source manifest")
    result = dict(base, requests=[])
    remaining = [MAX_BYTES]
    service_log = _ServiceLog(base)
    seen = set()
    trainer = None
    for role, host, boot, path in sources:
        identity = (role, token(host), token(boot))
        require(role in ROLES and identity not in seen, "duplicate source or role")
        if role == "trainer":
            require(trainer is None, "inconsistent trainer host or boot")
            trainer = identity
        seen.add(identity)
        scope = [token(base[k]) for k in ("job", "cluster", "capture_id", "snapshot_ref")] + [host, boot, role]
        device = Callbacks(base, host, boot) if role == "server" else None
        for kind, row in _journal(Path(path), scope, remaining):
            if kind in KINDS:
                device.accept(kind, row)
            elif kind == "MINIO_BIND":
                name, op, *fields = row
                member = device.logical[token(name)]
                require(base["backend"] == "object" and "object_token" not in member and member["operation"] == op,
                        "conflicting audit evidence")
                member.update(_object(fields, base["endpoint_scope"]))
            elif role == "server":
                service_log.progress(kind, row, host, boot)
            elif kind in ("3FS", "OBJECT"):
                require(len(result["requests"]) < 16384, "request count exceeded")
                result["requests"].append(_request(kind, row, base))
            elif kind == "S3_RETRY":
                rid, attempt, wire, start, code = row
                retries = result.setdefault("unversioned_attempts", [])
                require(base["backend"] == "object" and len(retries) < 16384, "invalid retry source")
                retries.append(dict(request_id=token(rid), attempt=integer(attempt, 1, 63),
                                    wire_request_id=token(wire), issue_ns=integer(start), http_code=integer(code, 400, 599)))
            elif kind in ("COMMIT", "MULTIPART"):
                require("commit" not in result, "duplicate commit")
                result["commit"] = _commit(kind, row, host, base)
            elif kind == "CHECKPOINT":
                require("checkpoint" not in result, "duplicate checkpoint")
                name, generation, shard, future, attempt, step, rank = row
                result["checkpoint"] = dict(id=token(name), generation=integer(generation), shard=token(shard),
                                            future_id=token(future), job_attempt=integer(attempt),
                                            step=integer(step, 0), rank=integer(rank, 0, (1 << 32) - 1))
            elif kind == "JOIN":
                require("join" not in result, "duplicate join")
                future, generation, begin, end, status = row
                result["join"] = dict(host=host, future_id=token(future), generation=integer(generation),
                                      begin_ns=integer(begin), end_ns=integer(end), status=outcome(status))
            elif kind == "GPU_KERNEL":
                join = result.get("join")
                generation, external, gpu, birth, pid, pidns, session, context, stream, lifetime = row
                require(join and join["status"] == "SATISFIED" and join["generation"] == integer(generation)
                        and "gpu_kernel" not in join, "unbound or duplicate checkpoint kernel")
                join["gpu_kernel"] = dict(boot=boot, external=integer(external, 1, (1 << 64) - 1),
                                          device=token(gpu), process_generation=integer(birth), pid=integer(pid),
                                          pid_namespace=integer(pidns), session=token(session),
                                          context=integer(context), stream=integer(stream, 0),
                                          stream_generation=integer(lifetime))
        if device and device.count:
            for hit in device.hits():
                require(hit["io_id"] not in service_log.rows and len(service_log.rows) < 16384,
                        "duplicate physical I/O")
                service_log.rows[hit["io_id"]] = hit
    require("checkpoint" in result and result["requests"] and service_log.rows, "missing execution source")
    require(all("complete_ns" in row for row in service_log.rows.values()), "missing terminal completion")
    wire = {}
    for request in result["requests"]:
        key = request.get("wire_request_id", request["request_id"]), request["attempt"]
        require(key not in wire, "ambiguous wire identity")
        wire[key] = request["request_id"]
    for row in service_log.rows.values():
        key = row["request_id"], row["attempt"]
        require(key in wire, "unbound wire request")
        if wire[key] != row["request_id"]:
            row.update(wire_request_id=row["request_id"], request_id=wire[key])
    result["services"] = sorted(service_log.rows.values(), key=lambda r: (r["attempt"], "ack_ns" in r, r["io_id"]))
    require(len(canonical(result)) <= MAX_BYTES, "capture capacity exceeded")
    host = min(host for role, host, boot in seen if role == "server")
    export(result, job=base["job"], cluster=base["cluster"], host=host)
    return result


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    for field in ("job", "host", "cluster"):
        cli.add_argument("--" + field, required=True)
    cli.add_argument("--source", action="append", nargs=4, metavar=("ROLE", "HOST", "BOOT", "PATH"), required=True)
    cli.add_argument("--manifest", action="store_true")
    args = cli.parse_args()
    try:
        raw = sys.stdin.buffer.read(MAX_BYTES + 1)
        require(len(raw) <= MAX_BYTES, "placement size exceeded")
        base = json.loads(raw, object_pairs_hook=unique_object)
        require(base["job"] == args.job and base["cluster"] == args.cluster, "foreign placement")
        capture = assemble(base, args.source)
        print(canonical(export(capture, job=args.job, cluster=args.cluster, host=args.host, manifest=args.manifest)))
    except (OSError, ValueError, KeyError, TypeError, AttributeError, OverflowError, IndexError, RecursionError) as error:
        cli.error(str(error) if isinstance(error, InvalidCapture) else "invalid storage journal")


if __name__ == "__main__":
    main()
