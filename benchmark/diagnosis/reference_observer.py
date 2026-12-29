# SPDX-License-Identifier: Apache-2.0
"""Bounded independent observation feeds and pinned HTTPS diagnosis reads for isolated trials."""

import http.client
import json
import os
import re
import secrets
import ssl
import threading
import time
from urllib.parse import urlsplit

from allocation import private, read_json, require, unique


class Feed:
    """Retain source sequence and observation losses. Never accept a trial result as an input."""

    def __init__(self, root, role, source, clock_error_ns, *, identity):
        self.root = private(root)
        require(role in ("workload", "monitor", "diagnosis") and 0 <= clock_error_ns < 1 << 63)
        require(set(identity) - {"replay_digest"} == {"id", "attempt", "profile", "family", "mode", "operation_id"})
        require(all(re.fullmatch("[a-f0-9]{32}", identity[k]) for k in ("id", "attempt")))
        self.path = self.root / f"{identity['id']}.{identity['attempt']}.{role}.json"
        self.header = dict(identity, role=role, version=1, source=source, clock_error_ns=clock_error_ns)
        self.lock = threading.Lock()
        self.size = len(json.dumps(self.header)) + 256
        self.closed = False
        self.rows = []
        self.lost = 0

    def record(self, kind, **fields):
        with self.lock:
            try:
                if self.closed or len(self.rows) == 4096:
                    raise ValueError("observer capacity")
                payload = json.dumps(dict(kind=kind, sequence=len(self.rows) + 1, **fields), allow_nan=False)
                self.size += len(payload) + 2
                require(self.size <= 1 << 20)
                self.rows.append(payload)
            except (TypeError, ValueError, RecursionError):
                self.lost += 1
                raise

    def seal(self, dropped):
        with self.lock:
            require(not self.closed and not self.lost and type(dropped) is int and dropped == 0)
            self.closed = True
        body = dict(self.header, last_seq=len(self.rows), dropped=dropped, complete=True,
                    records=[json.loads(row) for row in self.rows])
        raw = json.dumps(body, allow_nan=False).encode()
        require(len(raw) <= 1 << 20)
        tmp = self.root / (".pending-" + secrets.token_hex(16))
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        try:
            with os.fdopen(fd, "wb") as out:
                out.write(raw)
                out.flush()
                os.fsync(out.fileno())
            os.link(tmp, self.path, follow_symlinks=False)
        finally:
            tmp.unlink()
        directory = os.open(self.root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)


class Monitor:
    """Read independent counters at both boundaries of an observed operation."""

    def __init__(self, feed, read_settings, read_count, clock=time.time_ns):
        self.feed, self.settings, self.captured, self.clock = feed, read_settings, read_count, clock

    def sample(self, boundary):
        require(boundary in ("before", "after"))
        self.feed.record(boundary, settings=self.settings(), captured=self.captured(), at_ns=self.clock())

    def edge(self, stage, begin):
        require(type(begin) is bool)
        self.feed.record("begin" if begin else "end", stage=stage, at_ns=self.clock())


def _get(config, pin):
    url = urlsplit(config["origin"])
    require(url.scheme == "https" and url.hostname and not url.username and not url.password
            and not url.query and not url.fragment and url.path in ("", "/"))
    context = ssl.create_default_context(cafile=config.get("ca"))
    context.load_cert_chain(config["cert"], config["key"])
    connection = http.client.HTTPSConnection(url.hostname, url.port, context=context, timeout=10)
    try:
        headers = {"Accept": "application/json"}
        if "token_file" in config:
            with open(config["token_file"], encoding="ascii") as source:
                key = source.read(8193).strip()
            require(key.isprintable() and 0 < len(key) <= 8192 and " " not in key)
            headers["Authorization"] = "Bearer " + key
        path = "/api/v1/diagnoses/" + pin["diagnosis_id"] + "?revision=" + pin["graph_revision"]
        connection.request("GET", path, headers=headers)
        with connection.getresponse() as response:
            require(response.status == 200)
            body = response.read((4 << 20) + 1)
            require(0 < len(body) <= 4 << 20)
            return json.loads(body, object_pairs_hook=unique)
    finally:
        connection.close()


def claims(config_path, directory, identity):
    config = read_json(config_path)
    pin = read_json(private(directory) / f"{identity['id']}.{identity['attempt']}.query.json")
    require(all(pin[key] == value for key, value in identity.items()) and
            re.fullmatch("[A-Za-z0-9_-]{1,128}", pin["diagnosis_id"]) and pin["snapshot_ref"] and
            re.fullmatch("[1-9][0-9]{0,18}", pin["graph_revision"]))
    report = _get(config, pin)
    require(report["status"] == "COMPLETE" and report["truncated"] is False and
            all(report[k] == pin[k] for k in ("tenant", "job_id", "snapshot_ref", "graph_revision", "target"))
            and report["tenant"] == config["tenant"] and len(report["claims"]) <= 4096)
    rows, seen = [], set()
    for claim in report["claims"]:
        require(claim["claim_id"] not in seen)
        seen.add(claim["claim_id"])
        if claim["level"] in ("L2", "L3"):
            require(claim["state"] == "VERIFIED" and claim["target"] == pin["target"] and claim["evidence_refs"]
                    and claim["rule_versions"])
            stage = config["stages"][claim["kind"]]
            rows.append(dict(kind="claim", level=claim["level"], stage=stage))
    return dict(identity, source=config["source"], clock_error_ns=0, records=rows,
                revision=pin["graph_revision"], snapshot=pin["snapshot_ref"], diagnosis_id=pin["diagnosis_id"])


class EngineEvents:
    """Independent callbacks for the trusted gateway's decoded SSE stream and native scheduler."""

    def __init__(self, feed, version, clock=time.time_ns):
        require(feed.header["family"] == "T4" and isinstance(version, str) and 0 < len(version) <= 64)
        self.feed, self.clock = feed, clock
        self.active, self.seen = {}, set()
        self.lock = threading.Lock()
        self.feed.record("metadata", engine_version=version)

    def start(self, request_id):
        with self.lock:
            require(re.fullmatch("[0-9a-f]{32}", request_id) and request_id not in self.seen and len(self.seen) < 2)
            self.seen.add(request_id)
            self.active[request_id] = dict(arrival_ns=self.clock())

    def phase(self, request_id, phase):
        with self.lock:
            if request_id in self.active:
                require(isinstance(phase, str) and re.fullmatch("[a-z_]{1,64}", phase))
                self.feed.record("engine", request_id=request_id, phase=phase, at_ns=self.clock())

    def message(self, request_id, event):
        with self.lock:
            current = self.active[request_id]
            require("error" not in event and "tokens" not in current)
            for choice in event["choices"]:
                require(choice["index"] == 0)
                if choice.get("text"):
                    at = self.clock()
                    current.setdefault("first_ns", at)
                    current["last_ns"] = at
            if event.get("usage"):
                usage = event["usage"]
                for field in ("prompt_tokens", "completion_tokens"):
                    require(type(usage[field]) is int and 0 < usage[field] <= 1 << 20)
                current.update(input_tokens=usage["prompt_tokens"], tokens=usage["completion_tokens"])

    def finish(self, request_id):
        with self.lock:
            current = self.active.pop(request_id)
            require("tokens" in current and "first_ns" in current)
            self.feed.record("client", request_id=request_id, **current)


class TargetEvents:
    """Observe exclusive file operations at a dedicated test service, independent of driver timings."""

    def __init__(self, feed, monitor, clock=time.time_ns):
        self.feed, self.monitor, self.clock = feed, monitor, clock
        self.lock = threading.Lock()
        self.targets = {}
        self.commit = self.consumed = None

    def target(self, path, attempt, status):
        expected = self.feed.header["operation_id"] + "-"
        require(path.name.startswith(expected) and path.name[len(expected):] in ("0", "1", "2"))
        key = int(path.name[len(expected):]), attempt
        with self.lock:
            require(key not in self.targets and status in ("SATISFIED", "ERROR"))
            self.targets[key] = dict(io_id=self.feed.header["operation_id"], target=key[0], attempt=attempt,
                                     ack_ns=self.clock(), status=status)

    def published(self, path):
        stamp = self.clock()
        metadata = read_json(path)
        accepted = metadata["accepted"]
        with self.lock:
            available = {key[0] for key, row in self.targets.items()
                         if row["status"] == "SATISFIED" and row["ack_ns"] <= stamp}
        require(path.name == self.feed.header["operation_id"] + "-commit" and self.commit is None
                and 0 < len(accepted) == len(set(accepted)) <= 2 and
                set(accepted) <= available)
        self.commit = dict(required_acks=len(accepted), commit_ns=stamp)

    def verified(self):
        require(self.commit and self.consumed is None)
        self.consumed = self.clock()

    def publish(self):
        require(self.consumed and self.targets)
        self.feed.record("metadata", consumed_ns=self.consumed, **self.commit)
        for row in sorted(self.targets.values(), key=lambda item: item["ack_ns"]):
            self.feed.record("target", **row)
        self.feed.seal(0)
        self.monitor.feed.seal(0)
