# SPDX-License-Identifier: Apache-2.0
"""Optional Botocore hooks for versioned reads, writes and multipart completion."""

from contextlib import ExitStack
import os
from pathlib import Path
import re
import secrets
import threading
import time
import zlib

from _records import digest, number, outcome, require, token
from storage_capture import MAX_BYTES, MAX_LINE


def _row(*fields):
    text = "\t".join(token(str(value)) if value != "" else "" for value in fields) + "\n"
    require(len(text) <= MAX_LINE, "S3 record capacity")
    return text.encode("ascii")


def _publish(path, content):
    path = Path(path)
    require(not path.name.endswith(".pending") and token(path.name) not in (".", ".."), "invalid journal name")
    root = os.open(path.parent, os.O_DIRECTORY | os.O_NOFOLLOW | os.O_RDONLY)
    try:
        info = os.fstat(root)
        require(info.st_uid == os.geteuid() and not info.st_mode & 0o077, "untrusted journal directory")
        pending = path.name + ".pending"
        fd = os.open(pending, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=root)
        with os.fdopen(fd, "wb") as stream:
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
        os.link(pending, path.name, src_dir_fd=root, dst_dir_fd=root, follow_symlinks=False)
        os.unlink(pending, dir_fd=root)
        os.fsync(root)
    finally:
        os.close(root)


class S3Observer:
    """Register on a quiescent client. Opaque mappings must be shared with the authorized server adapter."""

    def __init__(self, client, opaque, capacity=1024):
        self._map = opaque
        self._events = client.meta.events
        self._endpoint = token(opaque("endpoint", client.meta.endpoint_url))
        self._capacity = number(capacity, 1, 16384)
        self._lock = threading.Lock()
        self._owner = os.getpid()
        self._context = "etrace_" + secrets.token_hex(16)
        self._rows = {}
        self._inflight = 0
        self._attempts = 0
        self._closed = False
        self.dropped = 0
        self._stack = None

    def __enter__(self):
        require(not self._closed and not self._stack and self._owner == os.getpid(), "invalid S3 observer lifetime")
        with ExitStack() as stack:
            for operation in ("GetObject", "PutObject", "UploadPart", "CompleteMultipartUpload"):
                for event, handler in (("before-parameter-build", self._begin), ("request-created", self._issue),
                                       ("response-received", self._response), ("after-call", self._end),
                                       ("after-call-error", self._failure)):
                    key = f"{event}.s3.{operation}"
                    identity = self._context + key
                    self._events.register(key, handler, unique_id=identity)
                    stack.callback(self._events.unregister, key, unique_id=identity)
            self._stack = stack.pop_all()
        return self

    def __exit__(self, *args):
        self._stack.close()
        self._closed = True

    def _begin(self, params, model, context, **kwargs):
        if os.getpid() != self._owner:
            return
        try:
            state = dict(start=time.time_ns(), operation=model.name, attempts=[], offset=0, length=None,
                         bucket=token(self._map("bucket", params["Bucket"])),
                         obj=token(self._map("object", params["Key"])), upload="", part=0)
            if model.name in ("UploadPart", "CompleteMultipartUpload"):
                state["upload"] = token(self._map("upload", params["UploadId"]))
                if model.name == "UploadPart":
                    state.update(part=number(params["PartNumber"], 1, 10000), length=number(params["ContentLength"]))
                else:
                    parts = params["MultipartUpload"]["Parts"]
                    require(isinstance(parts, list) and 1 <= len(parts) <= 64, "multipart capacity")
                    state["parts"] = [(number(p["PartNumber"], 1, 10000), self._tag(p["ETag"])) for p in parts]
            elif model.name == "PutObject":
                state.update(length=number(params["ContentLength"]), offset=number(params.get("WriteOffsetBytes", 0), 0))
            else:
                require("PartNumber" not in params, "unsupported read by part")
                if "VersionId" in params:
                    state["pinned"] = token(self._map("version", params["VersionId"]))
                if "Range" in params:
                    match = re.fullmatch(r"bytes=([0-9]{1,19})-([0-9]{1,19})", params["Range"])
                    require(match, "unsupported object extent")
                    offset = number(int(match[1]), 0)
                    state.update(offset=offset, length=number(int(match[2]) - offset + 1))
            with self._lock:
                require(self._attempts + self._inflight < self._capacity, "S3 capture capacity")
                context[self._context] = state
                self._inflight += 1
        except Exception:
            with self._lock:
                self.dropped += 1

    def _tag(self, raw):
        require(isinstance(raw, str) and 0 < len(raw) <= 1024, "invalid part tag")
        return digest(self._context, raw)

    def _issue(self, request, **kwargs):
        if self._owner != os.getpid():
            return
        context = request.context
        if self._context in context:
            context[self._context]["issue"] = time.time_ns()

    def _response(self, context, parsed_response, response_dict, **kwargs):
        if self._owner != os.getpid() or self._context not in context:
            return
        try:
            state = context[self._context]
            attempts = state["attempts"]
            require(len(attempts) < 64 and context["retries"]["attempt"] == len(attempts) + 1,
                    "unknown retry order")
            wire = token(self._map("request", parsed_response["ResponseMetadata"]["RequestId"]))
            attempts.append((wire, state.pop("issue"), number(response_dict["status_code"], 100, 599)))
        except Exception:
            with self._lock:
                self.dropped += 1

    def _end(self, parsed, context, http_response, **kwargs):
        if self._owner != os.getpid() or self._context not in context:
            return
        try:
            state = context.pop(self._context)
            metadata = parsed["ResponseMetadata"]
            code = http_response.status_code
            require(200 <= code < 300 and "Error" not in parsed, "failed S3 call")
            request = token(self._map("request", metadata["RequestId"]))
            attempts = state["attempts"]
            if not attempts:
                attempts.append((request, state["start"], code))
            require(len(attempts) == number(metadata["RetryAttempts"], 0, 63) + 1
                    and attempts[-1][0] == request and attempts[-1][2] == code
                    and all(a[2] >= 400 and a[1] <= b[1] for a, b in zip(attempts, attempts[1:])),
                    "inconsistent S3 attempts")
            if state["part"]:
                state["tag"] = self._tag(parsed["ETag"])
            else:
                require(parsed.get("VersionId") and parsed["VersionId"].lower() != "null", "missing S3 version")
                version = token(self._map("version", parsed["VersionId"]))
                require(state.get("pinned", version) == version, "S3 version mismatch")
                state["version"] = version
            if state["operation"] == "GetObject":
                observed = number(parsed["ContentLength"])
                if state["length"] is not None:
                    require(observed == state["length"] and code == 206, "partial S3 range")
                    extent = re.fullmatch(r"bytes (\d+)-(\d+)/\d+", parsed["ContentRange"])
                    require(extent and int(extent[1]) == state["offset"]
                            and int(extent[2]) == state["offset"] + observed - 1, "S3 range mismatch")
                else:
                    require(code == 200, "unexpected partial response")
                state["length"] = observed
            with self._lock:
                require(request not in self._rows and self._attempts + len(attempts) <= self._capacity,
                        "duplicate request or capture capacity")
                self._attempts += len(attempts)
                self._rows[request] = state
        except Exception:
            with self._lock:
                self.dropped += 1
        finally:
            with self._lock:
                self._inflight -= 1

    def _failure(self, context, **kwargs):
        if self._owner == os.getpid() and context.pop(self._context, None) is not None:
            with self._lock:
                self._inflight -= 1
                self.dropped += 1

    def _resolved(self):
        parts = {}
        resolved = {}
        for request, row in self._rows.items():
            if row["part"]:
                key = row["bucket"], row["obj"], row["upload"], row["part"]
                require(key not in parts, "ambiguous upload part")
                parts[key] = request, row
            elif not row["upload"]:
                resolved[request] = row
        for request, row in self._rows.items():
            if "parts" not in row:
                continue
            cursor, previous = 0, 0
            for part, tag in row["parts"]:
                key = row["bucket"], row["obj"], row["upload"], part
                require(part > previous and key in parts, "missing or unordered upload part")
                rid, member = parts.pop(key)
                require(member["tag"] == tag and member["attempts"][-1][1] <= row["attempts"][-1][1],
                        "unmatched upload evidence")
                resolved[rid] = dict(member, offset=cursor, version=row["version"])
                cursor = number(cursor + member["length"])
                previous = part
            resolved[request] = dict(row, length=cursor)
        require(not parts, "upload never completed")
        return resolved

    def _commit(self, host, commit, resolved):
        request = token(commit["request_id"])
        require(commit["host"] == host and request in resolved and commit["predicate"] in ("ANY", "ALL", "QUORUM")
                and isinstance(commit["accepted"], list)
                and len(commit["accepted"]) == number(commit["required"], 1, 64), "unbound S3 commit")
        row = resolved[request]
        require(not row["part"] and number(commit["attempt"]) == len(row["attempts"]), "unbound S3 attempt")
        fields = (request, commit["attempt"], number(commit["at_ns"]), outcome(commit["status"]),
                  commit["predicate"], commit["required"], number(commit.get("decode_start_ns", 0), 0),
                  number(commit.get("decode_ns", 0), 0), *map(token, commit["accepted"]))
        if "parts" in row:
            require(commit["predicate"] == "ALL" and commit["required"] == len(row["parts"])
                    and commit.get("metadata_status") == "SATISFIED", "unconfirmed multipart metadata")
            return _row("MULTIPART", self._endpoint, row["bucket"], row["obj"], row["version"], row["upload"], 0,
                        0, row["length"], "SATISFIED", "SATISFIED", *fields)
        return _row("COMMIT", *fields)

    def seal(self, path, base, *, host, boot, commit=None):
        """A response proves no replica selection. Supply commit only from an independent protocol observer."""
        require(self._owner == os.getpid() and self._closed and not self._inflight and not self.dropped and self._rows,
                "incomplete client capture")
        require(base["backend"] == "object" and base["endpoint_scope"] == self._endpoint, "endpoint mismatch")
        header = _row("ETRACE_STORAGE_1", token(base["job"]), token(base["cluster"]), token(base["capture_id"]),
                      token(base["snapshot_ref"]), token(host), token(boot), "client")
        records, observed = [], set()
        resolved = self._resolved()
        for request, row in resolved.items():
            for attempt, (wire, start, status) in enumerate(row["attempts"], 1):
                require(wire not in observed, "reused S3 wire identity")
                observed.add(wire)
                # A later version cannot identify a previous failed, unversioned operation.
                if status >= 400 and "pinned" not in row:
                    records.append(_row("S3_RETRY", request, attempt, wire, start, status))
                    continue
                if "parts" in row:
                    continue
                op = "READ" if row["operation"] == "GetObject" else "WRITE"
                records.append(_row("OBJECT", request, attempt, op, row["offset"], row["length"], start,
                                    self._endpoint, row["bucket"], row["obj"], row["version"], row["upload"],
                                    row["part"], *([wire] if len(row["attempts"]) > 1 else [])))
        if commit is not None:
            records.append(self._commit(host, commit, resolved))
        body = header + b"".join(records)
        require(len(body) + 64 <= MAX_BYTES, "client journal capacity")
        _publish(path, body + _row("SEAL", len(records), zlib.crc32(body)))
