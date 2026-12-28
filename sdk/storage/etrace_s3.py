# SPDX-License-Identifier: Apache-2.0
"""Optional Botocore hooks for single-attempt versioned S3 reads and writes."""

from contextlib import ExitStack
import os
from pathlib import Path
import re
import secrets
import threading
import time
import zlib

from _records import number, outcome, require, token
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
        self._closed = False
        self.dropped = 0
        self._stack = None

    def __enter__(self):
        require(not self._closed and not self._stack and self._owner == os.getpid(), "invalid S3 observer lifetime")
        with ExitStack() as stack:
            for operation in ("GetObject", "PutObject"):
                for event, handler in (("before-parameter-build", self._begin), ("after-call", self._end),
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
            start = time.time_ns()
            op = "READ" if model.name == "GetObject" else "WRITE"
            offset, length = 0, None
            require("PartNumber" not in params, "part requires native upload evidence")
            if op == "WRITE":
                length = number(params["ContentLength"])
                offset = number(params.get("WriteOffsetBytes", 0), 0)
            elif "Range" in params:
                match = re.fullmatch(r"bytes=([0-9]{1,19})-([0-9]{1,19})", params["Range"])
                require(match, "unsupported object extent")
                offset = number(int(match[1]), 0)
                length = number(int(match[2]) - offset + 1)
            bucket = token(self._map("bucket", params["Bucket"]))
            obj = token(self._map("object", params["Key"]))
            with self._lock:
                require(len(self._rows) + self._inflight < self._capacity, "S3 capture capacity")
                context[self._context] = start, op, bucket, obj, offset, length
                self._inflight += 1
        except Exception:
            with self._lock:
                self.dropped += 1

    def _end(self, parsed, context, http_response, **kwargs):
        if self._owner != os.getpid() or self._context not in context:
            return
        try:
            start, op, bucket, obj, offset, length = context.pop(self._context)
            metadata = parsed["ResponseMetadata"]
            require(200 <= http_response.status_code < 300 and metadata.get("RetryAttempts") == 0,
                    "failed or retried S3 call")
            require(parsed.get("VersionId") and parsed["VersionId"] != "null", "missing S3 version")
            request = token(self._map("request", metadata["RequestId"]))
            version = token(self._map("version", parsed["VersionId"]))
            if op == "READ":
                observed = number(parsed["ContentLength"])
                if length is not None:
                    require(observed == length and http_response.status_code == 206, "partial S3 range")
                    extent = re.fullmatch(r"bytes (\d+)-(\d+)/\d+", parsed["ContentRange"])
                    require(extent and int(extent[1]) == offset and int(extent[2]) == offset + observed - 1,
                            "S3 range mismatch")
                length = observed
            encoded = _row("OBJECT", request, 1, op, offset, length, start, self._endpoint, bucket, obj, version, "", 0)
            with self._lock:
                require(request not in self._rows, "reused S3 request identity")
                self._rows[request] = encoded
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

    def seal(self, path, base, *, host, boot, commit=None):
        """A response proves no replica selection. Supply commit only from an independent protocol observer."""
        require(self._owner == os.getpid() and self._closed and not self._inflight and not self.dropped and self._rows,
                "incomplete client capture")
        require(base["backend"] == "object" and base["endpoint_scope"] == self._endpoint, "endpoint mismatch")
        header = _row("ETRACE_STORAGE_1", token(base["job"]), token(base["cluster"]), token(base["capture_id"]),
                      token(base["snapshot_ref"]), token(host), token(boot), "client")
        records = list(self._rows.values())
        if commit is not None:
            require(commit["host"] == host and commit["request_id"] in self._rows and commit["attempt"] == 1
                    and commit["predicate"] in ("ANY", "ALL", "QUORUM")
                    and isinstance(commit["accepted"], list)
                    and len(commit["accepted"]) == number(commit["required"], 1, 64), "unbound S3 commit")
            records.append(_row("COMMIT", commit["request_id"], 1, number(commit["at_ns"]), outcome(commit["status"]),
                                commit["predicate"], commit["required"], number(commit.get("decode_start_ns", 0), 0),
                                number(commit.get("decode_ns", 0), 0), *map(token, commit["accepted"])))
        body = header + b"".join(records)
        require(len(body) + 64 <= MAX_BYTES, "client journal capacity")
        _publish(path, body + _row("SEAL", len(records), zlib.crc32(body)))
