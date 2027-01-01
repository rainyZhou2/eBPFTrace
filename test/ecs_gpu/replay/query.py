"""Replay original SDK events through isolated Collector, ClickHouse, Worker and HTTPS Query."""

import argparse
import hashlib
import json
import os
import secrets
import signal
import socket
import ssl
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request
from contextlib import ExitStack
from pathlib import Path

from inputs import capture, encode, require, save, targets
from storage import field_targets, tags, verify_storage

SRC = Path("/configs")
OUT = Path("/result/query")
KEYS = Path("/keys")
BINARY = "/build/etrace"


def configure(job, sources):
    os.environ.update(
        ETRACE_CAUSALITY_TENANT="gpu-lab",
        ETRACE_INGEST_TOKEN=secrets.token_hex(24),
        ETRACE_QUERY_TOKEN=secrets.token_hex(24),
        CLICKHOUSE_ADDR="127.0.0.1:9000",
        CLICKHOUSE_USER="etrace",
    )
    subprocess.run(
        [
            "openssl",
            "req",
            "-new",
            "-x509",
            "-days",
            "1",
            "-nodes",
            "-newkey",
            "rsa:2048",
            "-subj",
            "/CN=localhost",
            "-addext",
            "subjectAltName=IP:127.0.0.1",
            "-keyout",
            "/keys/server.key",
            "-out",
            "/keys/server.pem",
        ],
        check=True,
        capture_output=True,
        timeout=20,
    )
    collector = (SRC / "collector.yaml").read_text().split("fact_policy:")[0]
    collector += "fact_policy:\n  evidence_grants:\n"
    grants = sorted({(e["host_id"], e["provider"]) for events in sources.values() for e in events})
    for host, provider in grants:
        grant = dict(job=job, host=host, provider=provider, token="${ETRACE_INGEST_TOKEN}")
        collector += "    - " + json.dumps(grant) + "\n"
    (KEYS / "collector.yaml").write_text(collector)
    (KEYS / "graph-worker.yaml").write_text(
        (SRC / "graph-worker.yaml").read_text().replace("poll_interval: 1s", "poll_interval: 200ms")
    )
    (KEYS / "query.yaml").write_text((SRC / "query.yaml").read_text())
    target = dict(
        target="127.0.0.1:4317",
        token="${ETRACE_INGEST_TOKEN}",
        tls=dict(enabled=True, ca_file="/keys/server.pem"),
    )
    save(KEYS / "push.yaml", dict(input="-", input_format="json", collector=target))


def start(stack, name):
    def stop(proc):
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=3)

    with (OUT / (name + ".log")).open("ab") as log:
        proc = subprocess.Popen(
            [BINARY, name, "-config", str(KEYS / (name + ".yaml"))], stdout=log, stderr=subprocess.STDOUT
        )
    stack.callback(stop, proc)
    if name in ("collector", "query"):
        deadline = time.monotonic() + 30
        while True:
            require(proc.poll() is None, name + " exited")
            try:
                port = 8080 if name == "query" else 4317
                with socket.create_connection(("127.0.0.1", port), timeout=1):
                    break
            except OSError:
                if time.monotonic() >= deadline:
                    raise TimeoutError(name)
                time.sleep(0.25)
    return proc


def push(sources):
    count = 0
    for rank in sorted(sources):
        events = sources[rank]
        for offset in range(0, len(events), 360):
            batch = events[offset : offset + 360]
            data = dict(batch_id=hashlib.sha256(encode(batch)).hexdigest()[:32], events=batch)
            proc = subprocess.run(
                [BINARY, "causality-push", "-config", "/keys/push.yaml"],
                input=encode(data),
                capture_output=True,
                timeout=20,
            )
            if proc.returncode:
                raise RuntimeError(f"collector rejected rank {rank}, offset {offset}, exit {proc.returncode}")
            count += len(batch)
    return count


class Query:
    def __init__(self):
        tls = ssl.create_default_context(cafile="/keys/server.pem")
        self.client = urllib.request.build_opener(
            urllib.request.ProxyHandler({}), urllib.request.HTTPSHandler(context=tls)
        )

    def request(self, path, file, body=None, key=None):
        headers = {
            "Content-Type": "application/json",
            "Authorization": "Bearer " + os.environ["ETRACE_QUERY_TOKEN"],
        }
        if key:
            headers["Idempotency-Key"] = key
        request = urllib.request.Request(
            "https://127.0.0.1:8080/api/v1/" + path, encode(body) if body else None, headers
        )
        for attempt in range(3):
            try:
                with self.client.open(request, timeout=12) as stream:
                    blob = stream.read(16 * 1024 * 1024 + 1)
                break
            except urllib.error.HTTPError as error:
                if error.code != 429 or attempt == 2:
                    raise
                error.close()
                time.sleep(0.25 * (attempt + 1))
        require(len(blob) <= 16 * 1024 * 1024, "unbounded query response")
        file.write_bytes(blob)
        return json.loads(blob)

    def submit(self, body, folder):
        save(folder / "request.json", body)
        key = hashlib.sha256(encode(body)).hexdigest()
        submitted = self.request("diagnoses", folder / "submitted.json", body, key)
        duplicate = self.request("diagnoses", folder / "duplicate.json", body, key)
        require(submitted["id"] == duplicate["id"], "diagnosis idempotency failed")
        changed = dict(body, end_ns=str(int(body["end_ns"]) + 1))
        try:
            self.request("diagnoses", folder / "unexpected.json", changed, key)
        except urllib.error.HTTPError as error:
            if error.code != 409:
                raise
            save(folder / "conflict.json", dict(status=error.code, rejected=changed))
        else:
            raise ValueError("conflicting key accepted")
        return "diagnoses/" + urllib.parse.quote(submitted["id"], safe="")

    def export(self, path, revision, folder):
        endpoints = {
            "collectives": "collectives",
            "critical-path": "critical-path",
            "nodes": "graph?type=nodes&limit=500",
            "edges": "graph?type=edges&limit=500",
            "aggregate_edges": "graph?type=aggregate_edges&limit=500",
        }
        nodes = []
        for name, endpoint in endpoints.items():
            url = path + "/" + endpoint + ("&" if "?" in endpoint else "?") + "revision=" + revision
            offset = 0
            for page in range(40):
                suffix = f"&offset={offset}" if offset else ""
                doc = self.request(url + suffix, folder / f"{name}{page}.json")
                require(doc["graph_revision"] == revision, "revision drift")
                if name == "nodes":
                    nodes.extend(doc["nodes"])
                if doc.get("next_offset") is None:
                    break
                require(doc["next_offset"] > offset, "non-monotonic graph offset")
                offset = doc["next_offset"]
            else:
                raise RuntimeError("graph export page limit reached")
        return nodes

    def poll(self, path, folder, worker):
        deadline = time.monotonic() + 40
        while time.monotonic() < deadline:
            doc = self.request(path, folder / "report.json")
            if doc["status"] in ("COMPLETE", "PARTIAL"):
                return doc
            require(
                worker.poll() is None and doc["status"] in ("QUEUED", "RUNNING", "RETRYING"),
                "diagnosis failed",
            )
            time.sleep(0.2)
        raise TimeoutError("diagnosis publication")


def diagnose(stack, job, cases, rank, fields, before_ms, after_ms, *, bounds=None):
    query = Query()
    rows = []
    worker = None
    for index, ((operation, sequence), event) in enumerate(cases):
        require(operation in ("cuda_api_error", "cuda_memcpy") or not fields, "bad activity kind")
        folder = OUT / f"{operation}-{sequence}"
        folder.mkdir()
        stamp = int(event["stamp"]["normalized_ns"])
        first, last = bounds if bounds is not None else (stamp, stamp)
        body = dict(
            job_id=job,
            target=event["id"],
            begin_ns=str(first - before_ms * 1000000),
            end_ns=str(last + after_ms * 1000000),
        )
        restart = index == 1
        if restart:
            worker.send_signal(signal.SIGSTOP)
            time.sleep(0.25)
        begin = time.monotonic_ns()
        path = query.submit(body, folder)
        if restart:
            require(query.request(path, folder / "pending.json")["status"] == "QUEUED", "not queued")
            worker.kill()
            worker.wait(timeout=5)
            worker = None
        if worker is None:
            worker = start(stack, "graph-worker")
        doc = query.poll(path, folder, worker)
        elapsed = time.monotonic_ns() - begin
        require(doc["target"] == {k: str(v) for k, v in event["id"].items()}, "wrong target")
        require(
            doc["coverage"]["rejected_events"] == 0 and doc["coverage"]["accepted_events"] > 0,
            "missing event coverage",
        )
        require(
            doc["peer_gpu_impact_ns"] is None and doc["critical_path_delay_ns"] is None,
            "unwarranted device attribution",
        )
        nodes = query.export(path, doc["graph_revision"], folder)
        if fields:
            matches = [n for n in nodes if n["event"] == doc["target"]]
            require(
                len(matches) == 1 and tags(matches[0]["resources"]) == tags(event["resources"]),
                "new fields absent or changed in target graph",
            )
        details = {}
        if "workload_phase" in event:
            matches = [n for n in nodes if n["event"] == doc["target"]]
            stage = event["workload_phase"]
            require(
                len(matches) == 1 and matches[0]["operation"] == stage["phase"],
                "inference target missing or changed in graph",
            )
            details = dict(unit_key=stage["unit_key"], token_index=int(stage["token_index"]))
            if "branch" in stage and "attempt" in stage:
                details.update(branch=stage["branch"], attempt=int(stage["attempt"]))
        rows.append(
            dict(
                operation=operation,
                sequence=sequence,
                rank=rank,
                path=folder.name,
                diagnosis=path,
                target=event["id"],
                revision=doc["graph_revision"],
                status=doc["status"],
                reasons=doc["unknown_reasons"],
                coverage=doc["coverage"],
                worker_restarted=restart,
                request_to_visible_ns=elapsed,
                peer_gpu_impact_ns=None,
                critical_path_delay_ns=None,
                **details,
            )
        )
        print(folder.name, doc["status"], flush=True)
    require(len(rows) >= 2 and len(set(row["diagnosis"] for row in rows)) == len(rows), "target count")
    return rows


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser()
    parser.add_argument("--job", required=True)
    parser.add_argument("--rank", type=int, default=2)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--fields", action="store_true")
    mode.add_argument("--rdma", action="store_true")
    mode.add_argument("--cupti-archive")
    mode.add_argument("--inference-archive")
    parser.add_argument("--gateway-sha256")
    parser.add_argument("--before-ms", type=int, default=210)
    parser.add_argument("--after-ms", type=int, default=100)
    args = parser.parse_args()
    require(1 <= args.before_ms <= 2000 and 1 <= args.after_ms <= 2000, "invalid query interval")
    bounds = None
    replay_mode = "offline_reingest"
    if args.gateway_sha256 is not None:
        from serving_events import capture_serving

        replay_mode = "serving_reingest"
        require(args.inference_archive, "gateway evidence requires an inference archive")
        sources, metadata, cases = capture_serving(
            Path("/data"), args.inference_archive, args.job, args.gateway_sha256
        )
        rank = None
    elif args.inference_archive is not None:
        from inference_events import capture_inference

        replay_mode = "inference_reingest"
        sources, metadata, cases = capture_inference(Path("/data"), args.inference_archive, args.job)
        rank = None
    elif args.cupti_archive is not None:
        from cupti_events import capture_cupti

        replay_mode = "cupti_reingest"
        sources, metadata, cases, bounds = capture_cupti(Path("/data"), args.cupti_archive, args.job)
        rank = None
    elif args.rdma:
        from rdma_events import capture_rdma, verify_rdma

        replay_mode = "rdma_reingest"
        sources, metadata, cases, endpoints, bounds = capture_rdma(Path("/data"), args.job)
        rank = None
    else:
        sources, metadata = capture(Path("/data"), args.job)
        rank = args.rank
        require(rank in sources, "rank not present")
        cases = sorted(targets(sources[rank]).items())
        if args.fields:
            cases = [
                ((event["activity"]["activity_kind"], i), event)
                for i, event in enumerate(field_targets(sources[rank]), 1)
            ]
    OUT.mkdir()
    configure(args.job, sources)
    with ExitStack() as stack:
        start(stack, "collector")
        start(stack, "query")
        require(push(sources) == metadata["events"], "push count")
        if args.fields:
            verify_storage(sources, OUT)
        elif args.inference_archive or args.rdma or args.cupti_archive:
            verify_storage(sources, OUT, identities_only=True)
        rows = diagnose(stack, args.job, cases, rank, args.fields, args.before_ms, args.after_ms, bounds=bounds)
        if args.cupti_archive:
            require(
                all(row["coverage"]["accepted_events"] == metadata["events"] for row in rows),
                "incomplete CUPTI query window",
            )
        if args.rdma:
            require(
                all(row["coverage"]["accepted_events"] == metadata["events"] for row in rows),
                "incomplete RDMA query window",
            )
            save(OUT / "rdma.json", verify_rdma(OUT, args.job, sources, cases, endpoints))
        save(
            OUT / "index.json",
            dict(
                status="PASS",
                mode=replay_mode,
                source=metadata,
                reports=rows,
                before_ms=args.before_ms,
                after_ms=args.after_ms,
            ),
        )


if __name__ == "__main__":
    main()
