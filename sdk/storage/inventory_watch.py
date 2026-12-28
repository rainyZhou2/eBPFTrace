# SPDX-License-Identifier: Apache-2.0
"""Persist bounded, replayable K8s/CMDB windows. No cluster writes or pod specs in the archive."""

import argparse
from contextlib import contextmanager
import fcntl
import http.client
import json
import os
from pathlib import Path
import secrets
import ssl
import stat
import time
from urllib.parse import quote, urlencode, urlsplit

from _inventory import _key
from _records import InvalidCapture, canonical, digest, number, require, token
from etrace_storage import unique_object
from etrace_topology import export

LIMIT = 16 << 20


class Expired(Exception):
    """No continuity proof to the new list revision."""


class Endpoint:
    def __init__(self, origin, token_file, ca):
        url = urlsplit(origin)
        require(url.scheme == "https" and url.hostname and not (url.username or url.password or url.query
                or url.fragment) and url.path in ("", "/"), "expected HTTPS origin")
        self.host, self.port = url.hostname, url.port
        self.context = ssl.create_default_context(cafile=ca)
        self.token_file = token_file
        self.deadline = 0
        self.remaining = LIMIT * 2

    @contextmanager
    def _stream(self, path, query):
        with open(self.token_file, "r", encoding="ascii") as stream:
            key = stream.read(8193).strip()
        require(0 < len(key) <= 8192 and key.isprintable() and " " not in key, "invalid token file")
        remaining = self.deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError
        connection = http.client.HTTPSConnection(self.host, self.port, timeout=min(12, remaining),
                                                  context=self.context)
        try:
            connection.request("GET", path + "?" + urlencode(query),
                               headers={"Authorization": "Bearer " + key, "Accept": "application/json"})
            with connection.getresponse() as response:
                if response.status == 410:
                    raise Expired
                require(response.status == 200 and response.getheader("Content-Encoding", "identity") == "identity",
                        "inventory read failed")
                yield response
        finally:
            connection.close()

    def _chunks(self, stream):
        while True:
            if time.monotonic() >= self.deadline:
                raise TimeoutError
            block = stream.read1(min(65536, self.remaining + 1))
            if not block:
                return
            self.remaining -= len(block)
            require(self.remaining >= 0, "remote inventory byte budget")
            yield block

    def get(self, path, **query):
        with self._stream(path, query) as stream:
            raw = bytearray()
            for block in self._chunks(stream):
                require(len(raw) + len(block) <= LIMIT, "page byte budget")
                raw.extend(block)
            return json.loads(raw, object_pairs_hook=unique_object)

    def watch(self, path, **query):
        with self._stream(path, dict(query, watch="true", timeoutSeconds=8)) as stream:
            left, count = LIMIT, 0
            pending = bytearray()
            for block in self._chunks(stream):
                left -= len(block)
                require(left >= 0, "oversized watch")
                lines = block.split(b"\n")
                for line in lines[:-1]:
                    count += 1
                    require(count <= 4096, "watch event budget")
                    pending.extend(line)
                    yield json.loads(pending, object_pairs_hook=unique_object)
                    pending.clear()
                pending.extend(lines[-1])
            if pending:
                raise Expired


class Archive:
    def __init__(self, directory):
        self.directory = directory

    def __enter__(self):
        self.fd = os.open(self.directory, os.O_DIRECTORY | os.O_RDONLY | os.O_NOFOLLOW)
        try:
            info = os.fstat(self.fd)
            require(info.st_uid == os.geteuid() and not info.st_mode & 0o077, "private archive required")
            fcntl.flock(self.fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            return self
        except BaseException:
            os.close(self.fd)
            raise

    def __exit__(self, *_):
        os.close(self.fd)

    def read(self, name):
        try:
            fd = os.open(name, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW, dir_fd=self.fd)
        except FileNotFoundError:
            return None
        with os.fdopen(fd, "rb") as stream:
            info = os.fstat(fd)
            require(stat.S_ISREG(info.st_mode) and not info.st_mode & 0o077 and info.st_nlink == 1
                    and info.st_uid == os.geteuid() and 0 < info.st_size <= LIMIT, "invalid archive entry")
            payload = stream.read(LIMIT + 1)
            require(len(payload) == info.st_size, "archive changed")
            return json.loads(payload, object_pairs_hook=unique_object)

    def put(self, name, data, *, replace=False):
        payload = canonical(data).encode()
        require(len(payload) <= LIMIT, "archive byte budget")
        if not replace:
            with os.scandir(self.fd) as entries:
                for index, _ in enumerate(entries):
                    require(index < 256, "archive full")
        tmp = ".new-" + secrets.token_hex(16)
        fd = os.open(tmp, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600, dir_fd=self.fd)
        try:
            with os.fdopen(fd, "wb") as stream:
                stream.write(payload)
                stream.flush()
                os.fsync(stream.fileno())
            if not replace:
                require(self.read(name) is None, "immutable inventory already exists")
            os.replace(tmp, name, src_dir_fd=self.fd, dst_dir_fd=self.fd)
        finally:
            try:
                os.unlink(tmp, dir_fd=self.fd)
            except FileNotFoundError:
                pass
        os.fsync(self.fd)

    def recover(self, binding):
        pending = self.read("pending.json")
        if pending is None:
            return None
        require(pending["cursor"]["binding"] == binding, "foreign pending capture")
        name = token(pending["file"])
        require(name.startswith(("gap-", "window-")), "invalid pending capture")
        payload = self.read(name)
        if payload is not None:
            require(digest(payload) == pending["checksum"], "damaged inventory window")
            self.put("cursor.json", pending["cursor"], replace=True)
        os.unlink("pending.json", dir_fd=self.fd)
        os.fsync(self.fd)
        return pending["result"] if payload is not None else None

    def advance(self, cursor, name, payload, result):
        self.put("pending.json", dict(cursor=cursor, file=name, checksum=digest(payload), result=result), replace=True)
        self.put(name, payload)
        return self.recover(cursor["binding"])


def _pod(row, deleted=False):
    metadata = row["metadata"]
    meta = dict(uid=token(metadata["uid"]))
    if "resourceVersion" in metadata:
        meta["resourceVersion"] = token(metadata["resourceVersion"])
    if deleted:
        return dict(metadata=meta)
    meta.update(labels=dict(job=token(metadata["labels"]["job"])))
    statuses = row["status"].get("containerStatuses", [])
    containers = [dict(containerID=s["containerID"], restartCount=s["restartCount"]) for s in statuses]
    return dict(metadata=meta, spec=dict(nodeName=token(row["spec"]["nodeName"])),
                status=dict(containerStatuses=containers))


def _cmdb_row(row):
    if isinstance(row, str):
        return token(row)
    allowed = ("id", "generation", "observed_ns", "valid_from_ns", "valid_until_ns", "required",
               "count", "available", "nic")
    result = {k: row[k] for k in allowed if k in row}
    if "members" in row:
        require(len(row["members"]) <= 64, "path budget")
        result["members"] = [_cmdb_row(v) for v in row["members"]]
    return result


def _objects(source, pods):
    active = {}
    if not pods:
        rack = source["rack"]
        active["rack", ""] = dict(id=rack) if isinstance(rack, str) else rack
    for page in source["pages"]:
        kinds = [("pod", "items")] if pods else [("nic", "nics"), ("path", "paths")]
        for kind, name in kinds:
            for row in page[name]:
                active[_key(kind, row)] = row
    return active


def _revision(source, pods):
    if pods:
        return token(source["pages"][0]["metadata"]["resourceVersion"])
    return token(source["revision"])


class Reader:
    def __init__(self, kubernetes, cmdb, archive, *, job, host, cluster, policy_hash, generation, clock_error_ns,
                 clock=time.time_ns):
        self.api, self.cmdb, self.archive = kubernetes, cmdb, archive
        self.scope = dict(job=token(job), host=token(host), cluster=token(cluster))
        require(host not in (".", ".."), "invalid host")
        self.meta = dict(version=1, job=job, cluster=cluster, policy_hash=token(policy_hash),
                         generation=number(generation), clock_error_ns=number(clock_error_ns, 0))
        self.binding = digest(self.meta, self.scope,
                              [(getattr(p, "host", None), getattr(p, "port", None)) for p in (kubernetes, cmdb)])
        self.clock = clock
        self.pods_path = "/api/v1/pods"
        self.cmdb_path = "/v1/nodes/" + quote(host, safe="") + "/inventory"
        self.selectors = dict(fieldSelector="spec.nodeName=" + host, labelSelector="job=" + job)

    def _list(self, pods):
        source, pages, cursor, seen, remaining = {}, [], "", set(), LIMIT
        for _ in range(256):
            if pods:
                query = dict(self.selectors, limit=256)
                if cursor:
                    query["continue"] = cursor
                row = self.api.get(self.pods_path, **query)
                meta = row["metadata"]
                next_cursor = meta.get("continue", "")
                page = dict(cursor=cursor, metadata={"continue": next_cursor,
                            "resourceVersion": token(meta["resourceVersion"])}, items=[_pod(p) for p in row["items"]])
                require(all(p["spec"]["nodeName"] == self.scope["host"] and
                            p["metadata"]["labels"]["job"] == self.scope["job"] for p in page["items"]),
                        "Kubernetes selector mismatch")
            else:
                row = self.cmdb.get(self.cmdb_path, cursor=cursor, limit=256)
                header = {k: row[k] for k in ("node_uid", "boot_id", "generation", "revision")}
                header["rack"] = _cmdb_row(row["rack"])
                require(not source or source == header, "CMDB drift")
                source = header
                next_cursor = row.get("next_cursor", "")
                page = dict(cursor=cursor, revision=token(row["revision"]), next_cursor=next_cursor,
                            nics=[_cmdb_row(r) for r in row["nics"]], paths=[_cmdb_row(r) for r in row["paths"]])
            remaining -= len(canonical(page))
            require(remaining >= 0 and isinstance(next_cursor, str) and len(next_cursor) <= 4096
                    and next_cursor not in seen, "cursor loop or byte budget")
            pages.append(page)
            if not next_cursor:
                return dict(source, pages=pages)
            seen.add(next_cursor)
            cursor = next_cursor
        raise InvalidCapture("page budget")

    def _anchor(self):
        before = self.clock()
        node = self.api.get("/api/v1/nodes/" + quote(self.scope["host"], safe=""))
        api, cmdb = self._list(True), self._list(False)
        api["node"] = dict(metadata={k: token(node["metadata"][k]) for k in ("name", "uid")},
                           status=dict(nodeInfo=dict(bootID=token(node["status"]["nodeInfo"]["bootID"]))))
        after = number(self.clock(), before)
        current = dict(kubernetes=api, cmdb=cmdb, before=before, after=after)
        export(self._capture(current, after, after + 1, after), **self.scope, manifest=True)
        return current

    def _capture(self, anchor, begin, end, observed):
        source = dict(self.meta, kubernetes=anchor["kubernetes"], cmdb=anchor["cmdb"], observed_ns=observed,
                      valid_from_ns=begin, valid_until_ns=end)
        key = digest(source)
        return dict(source, snapshot_ref=key, capture_id=key)

    def _changes(self, pods, old, new, begin, end):
        revision, target = _revision(old, pods), _revision(new, pods)
        current_state = _objects(old, pods)
        expected = _objects(new, pods)
        if target == revision:
            if current_state != expected:
                raise Expired
            return []
        if pods:
            stream = self.api.watch(self.pods_path, **self.selectors, resourceVersion=revision,
                                    allowWatchBookmarks="true")
        else:
            stream = self.cmdb.watch(self.cmdb_path, revision=revision)
        changes = []
        previous = begin
        try:
            for event in stream:
                action, obj = event["type"], event["object"]
                if action == "ERROR":
                    if obj.get("code") == 410:
                        raise Expired
                    raise InvalidCapture("watch error")
                current = token(obj["metadata"]["resourceVersion"] if pods else event["revision"])
                if action != "BOOKMARK":
                    require(action in ("ADDED", "MODIFIED", "DELETED") and len(changes) < 4096,
                            "invalid watch event")
                    if pods:
                        effective = obj["metadata"].get("annotations", {}).get("etrace.io/effective-ns", "")
                        if not effective or not effective.isascii() or not effective.isdecimal():
                            raise Expired
                        change = dict(object=_pod(obj, action == "DELETED"))
                        effective = int(effective)
                    else:
                        if event["previous_revision"] != revision:
                            raise Expired
                        change = dict(kind=token(event["kind"]), revision=current, object=_cmdb_row(obj))
                        effective = event["effective_ns"]
                    key = _key(change.get("kind", "pod"), change["object"])
                    if (key in current_state) != (action != "ADDED"):
                        raise Expired
                    if action == "DELETED":
                        del current_state[key]
                    else:
                        current_state[key] = change["object"]
                    observed = self.clock()
                    if not previous <= number(effective) <= observed:
                        raise Expired
                    previous = effective
                    if effective < end:
                        changes.append(dict(change, type=action, effective_ns=effective,
                                            observed_ns=observed, previous_revision=revision))
                    revision = current
                if current == target:
                    if current_state != expected:
                        raise Expired
                    return changes
        finally:
            stream.close()
        raise Expired

    def cycle(self):
        self.api.deadline = self.cmdb.deadline = time.monotonic() + 60
        self.api.remaining = self.cmdb.remaining = 2 * LIMIT
        recovered = self.archive.recover(self.binding)
        if recovered is not None:
            return recovered
        saved = self.archive.read("cursor.json")
        if saved is not None:
            require(saved["binding"] == self.binding and digest(saved["anchor"]) == saved["checksum"],
                    "wrong scope or damaged cursor")
        try:
            current = self._anchor()
        except Expired:
            current = self._anchor()
        cursor = dict(binding=self.binding, anchor=current, checksum=digest(current))
        result = dict(status="LISTED")
        if saved:
            old = saved["anchor"]
            error = self.meta["clock_error_ns"]
            begin, end = old["after"] + error, current["before"] - error
            require(begin < end, "clock regression or window too short")
            try:
                if (old["kubernetes"]["node"] != current["kubernetes"]["node"] or
                        old["cmdb"]["generation"] != current["cmdb"]["generation"]):
                    raise Expired
                for name in ("kubernetes", "cmdb"):
                    old[name]["changes"] = self._changes(name == "kubernetes", old[name], current[name], begin, end)
                source = self._capture(old, begin, end, self.clock())
                meta = export(source, **self.scope, manifest=True)
                filename = "window-" + source["capture_id"] + ".json"
                result = dict(status="COMPLETE", file=filename, **meta)
                return self.archive.advance(cursor, filename, source, result)
            except Expired:
                result = dict(status="GAP", validFromNs=str(begin), validUntilNs=str(end),
                              complete=False, missingReasons=["watch_continuity_lost"])
                return self.archive.advance(cursor, "gap-" + digest(result, self.binding) + ".json", result, result)
        self.archive.put("cursor.json", cursor, replace=True)
        return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    for name in ("job", "host", "cluster", "policy-hash", "kubernetes", "cmdb"):
        parser.add_argument("--" + name, required=True)
    for name in ("kubernetes", "cmdb"):
        parser.add_argument("--" + name + "-token-file", required=True)
        parser.add_argument("--" + name + "-ca")
    parser.add_argument("--generation", type=int, required=True)
    parser.add_argument("--clock-error-ns", type=int, required=True)
    parser.add_argument("--cycles", type=int, default=2)
    parser.add_argument("--interval", type=int, default=10)
    args = parser.parse_args()
    try:
        with Archive(args.archive) as archive:
            reader = Reader(Endpoint(args.kubernetes, args.kubernetes_token_file, args.kubernetes_ca),
                            Endpoint(args.cmdb, args.cmdb_token_file, args.cmdb_ca), archive,
                            job=args.job, host=args.host, cluster=args.cluster, policy_hash=args.policy_hash,
                            generation=args.generation, clock_error_ns=args.clock_error_ns)
            gap = False
            for i in range(number(args.cycles, 1, 256)):
                if i:
                    time.sleep(number(args.interval, 1, 3600))
                result = reader.cycle()
                print(canonical(result), flush=True)
                gap |= result["status"] == "GAP"
            return int(gap)
    except (ValueError, TypeError, AttributeError, KeyError, OSError, http.client.HTTPException,
            RecursionError, Expired):
        parser.error("unavailable inventory, untrusted archive or invalid window")


if __name__ == "__main__":
    raise SystemExit(main())
