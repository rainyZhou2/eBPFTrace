# SPDX-License-Identifier: Apache-2.0
"""Bind incoming MinIO audit entries to independently observed target I/O, without storing raw audit data."""

import zlib

from _records import number, outcome, require, token
from etrace_s3 import _publish, _row
from storage_capture import MAX_BYTES, _ServiceLog, integer


def _audit(entries, deployment, opaque):
    requests, uploads, seen = {}, {}, set()
    for entry in entries:
        require(len(seen) < 16384 and entry["version"] == "1" and entry["deploymentid"] == deployment
                and entry.get("trigger", entry.get("event")) == "incoming", "foreign audit entry")
        api, query = entry["api"], entry.get("requestQuery", {})
        name = api["name"]
        require(name in ("PutObject", "GetObject", "PutObjectPart", "CompleteMultipartUpload"),
                "unsupported object operation")
        request = token(opaque("request", entry["requestID"]))
        require(request not in seen, "duplicate audit request")
        seen.add(request)
        bucket, obj = token(opaque("bucket", api["bucket"])), token(opaque("object", api["object"]))
        versions = [v for k, v in entry.get("responseHeader", {}).items() if k.lower() == "x-amz-version-id"]
        if "versionId" in query:
            versions.append(query["versionId"])
        status = number(api["statusCode"], 100, 599)
        upload, part, version = "", 0, ""
        if name in ("PutObjectPart", "CompleteMultipartUpload"):
            upload = token(opaque("upload", query["uploadId"]))
        if name == "PutObjectPart":
            part = integer(query["partNumber"], 1, 10000)
        else:
            require(len(set(versions)) == 1 and versions[0] and versions[0].lower() != "null",
                    "missing or ambiguous object version")
            version = token(opaque("version", versions[0]))
        if name == "CompleteMultipartUpload":
            key = bucket, obj, upload
            require(key not in uploads and 200 <= status < 300 and not entry.get("error"),
                    "unverified upload completion")
            uploads[key] = version
        else:
            requests[request] = ("READ" if name == "GetObject" else "WRITE", bucket, obj, version, upload, part,
                                 200 <= status < 300 and not entry.get("error"))
    return requests, uploads


def seal_server(path, base, entries, hits, *, host, boot, deployment, opaque):
    """Import a host's authorized audit slice and device callbacks. Call outside request handlers."""
    require(base["backend"] == "object" and deployment, "invalid object source")
    endpoint = token(base["endpoint_scope"])
    requests, uploads = _audit(entries, deployment, opaque)
    spool = bytearray(_row("ETRACE_STORAGE_1", token(base["job"]), token(base["cluster"]), token(base["capture_id"]),
                           token(base["snapshot_ref"]), token(host), token(boot), "server"))
    journal = _ServiceLog(base)
    count = 0

    def add(*fields):
        nonlocal count
        data = _row(*fields)
        require(count < 65536 and len(spool) + len(data) + 64 <= MAX_BYTES, "server journal capacity")
        kind, *values = data[:-1].decode("ascii").split("\t")
        journal.progress(kind, values, host, boot)
        spool.extend(data)
        count += 1

    for hit in hits:
        wire, io = token(hit["request_id"]), token(hit["io_id"])
        require(wire in requests and hit["actual_hit"] is True and hit["host_boot"] == boot
                and type(hit["buffered"]) is bool, "missing independent device observation")
        op, bucket, obj, version, upload, part, success = requests[wire]
        if upload:
            require((bucket, obj, upload) in uploads, "missing upload completion")
            version = uploads[bucket, obj, upload]
        require(hit["operation"] == op and (success or hit.get("ack_status") != "SATISFIED"),
                "audit and target disagree")
        for field, expected in (("version_id", version), ("object_token", obj), ("bucket_token", bucket),
                                ("upload_id", upload), ("part_no", part)):
            require(hit.get(field, expected) == expected, "independent object identity mismatch")
        add("ISSUE", wire, hit["attempt"], io, hit["target"], hit["device"], hit["target_generation"],
            hit["device_generation"], hit["role"], hit["fragment"], hit["offset"], hit["length"], hit["issue_ns"],
            int(hit["buffered"]), hit.get("retry_of", ""), hit.get("backoff_ns", 0), hit.get("physical_id", ""),
            endpoint, bucket, obj, version, upload, part, op)
        if "writeback_id" in hit:
            add("WRITEBACK", io, hit["writeback_id"], hit["dirty_ns"], hit["writeback_ns"])
        if "service_ns" in hit:
            add("DISPATCH", io, hit["service_ns"])
        if "completed_length" in hit:
            add("COMPLETE_WRITE", io, hit["complete_ns"], outcome(hit["status"]), hit["completed_length"])
        else:
            add("COMPLETE", io, hit["complete_ns"], outcome(hit["status"]))
        if hit.get("durable") is True:
            add("DURABLE", io, hit["flush_start_ns"], hit["flush_end_ns"])
        if "ack_ns" in hit:
            segments = hit.get("segments", [])
            require(isinstance(segments, list) and len(segments) <= 64, "segment count")
            add("ACK", io, hit["ack_ns"], outcome(hit["ack_status"]), *segments)
    require(count, "audit alone cannot establish physical I/O")
    spool.extend(_row("SEAL", count, zlib.crc32(spool)))
    _publish(path, spool)


def seal_device(path, base, entries, callbacks, *, host, boot, deployment, opaque):
    """Bind a Go target journal to independently tokenized MinIO audit responses."""
    from pathlib import Path
    from _device import Callbacks, KINDS
    from storage_capture import _journal

    require(base["backend"] == "object" and deployment, "invalid object source")
    endpoint = token(base["endpoint_scope"])
    requests, uploads = _audit(entries, deployment, opaque)
    scope = [token(base[k]) for k in ("job", "cluster", "capture_id", "snapshot_ref")] + [host, boot, "server"]
    device = Callbacks(base, host, boot)
    spool = bytearray(_row("ETRACE_STORAGE_1", *scope))
    for kind, fields in _journal(Path(callbacks), scope, [MAX_BYTES]):
        require(kind in KINDS, "unexpected device record")
        device.accept(kind, fields)
        spool.extend(_row(kind, *fields))
    for hit in device.hits():
        require(hit["request_id"] in requests, "unaudited operation")
    count = device.count
    for name, target in device.logical.items():
        op, bucket, obj, version, upload, part, success = requests[target["request_id"]]
        if upload:
            version = uploads[bucket, obj, upload]
        require(target["operation"] == op and (success or "ack_ns" not in target), "contradictory audit status")
        binding = _row("MINIO_BIND", name, op, endpoint, bucket, obj, version, upload, part)
        require(count < 65536 and len(spool) + len(binding) + 64 <= MAX_BYTES, "device journal capacity")
        spool.extend(binding)
        count += 1
    spool.extend(_row("SEAL", count, zlib.crc32(spool)))
    _publish(path, spool)


def _entries(stream):
    import json
    from etrace_storage import unique_object
    from storage_capture import MAX_LINE

    remaining = MAX_BYTES
    for _ in range(16385):
        raw = stream.readline(MAX_LINE + 1)
        if not raw:
            return
        remaining -= len(raw)
        require(remaining >= 0 and len(raw) <= MAX_LINE and raw.endswith(b"\n"), "invalid MinIO audit framing")
        try:
            entry = json.loads(raw, object_pairs_hook=unique_object)
        except (ValueError, UnicodeError, RecursionError):
            raise ValueError("invalid MinIO audit JSON") from None
        require(isinstance(entry, dict), "invalid MinIO audit entry")
        yield entry
    raise ValueError("MinIO audit capacity")


def export_audit(path, base, authenticated_stream, callbacks, sources, *, host, boot, deployment, opaque):
    """Drain one authorized, capture-scoped audit JSONL stream into a host-local FactBatch."""
    from storage_capture import assemble, export

    seal_device(path, base, _entries(authenticated_stream), callbacks, host=host, boot=boot,
                deployment=deployment, opaque=opaque)
    capture = assemble(base, [("server", host, boot, path), *sources])
    return export(capture, job=base["job"], cluster=base["cluster"], host=host)
