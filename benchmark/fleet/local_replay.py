# SPDX-License-Identifier: Apache-2.0
"""Closed-loop, isolated ClickHouse recovery drill with immutable CUPTI input."""

import argparse
from contextlib import ExitStack
import hashlib
import json
import os
from pathlib import Path
import signal
import time


def check_report(report, target, count):
    if report["status"] not in ("COMPLETE", "PARTIAL") or report["target"] != {
        k: str(v) for k, v in target.items()
    }:
        raise ValueError("unpublished or foreign target")
    expected = dict(
        accepted_events=count, rejected_events=0, conflicting_ids=0, duplicate_events=0, sources_with_gaps=0
    )
    if any(type(report["coverage"][k]) is not int or report["coverage"][k] != v for k, v in expected.items()):
        raise ValueError("incomplete application-level coverage")
    if report["peer_gpu_impact_ns"] is not None or report["critical_path_delay_ns"] is not None:
        raise ValueError("unexpected device loss from standalone CUPTI input")


def summarize(rows, waves, width):
    if len(rows) != waves * width or len({r["path"] for r in rows}) != len(rows):
        raise ValueError("missing or reused diagnosis")
    if [r["wave"] for r in rows] != [n // width for n in range(len(rows))]:
        raise ValueError("wrong wave boundaries")
    if any(r["start_ns"] >= r["visible_ns"] for r in rows):
        raise ValueError("invalid visibility time")

    def timings(group):
        samples = sorted(r["visible_ns"] - r["start_ns"] for r in group)
        duration = max(r["visible_ns"] for r in group) - min(r["start_ns"] for r in group)
        return dict(
            count=len(group),
            duration_ns=duration,
            requests_per_second=len(group) * 1e9 / duration,
            **{f"p{p}_ns": samples[(p * len(samples) - 1) // 100] for p in (50, 95, 99)},
        )

    return dict(recovery=timings(rows[:width]), steady=timings(rows[width:]), production_accepted=False)


def terminate(process):
    process.kill()
    if process.wait(timeout=5) != -signal.SIGKILL:
        raise RuntimeError("unexpected test process exit")


def worker_rss_kib(process):
    for line in Path(f"/proc/{process.pid}/status").read_text().splitlines():
        if line.startswith("VmRSS:"):
            return int(line.split()[1])
    raise ValueError("missing worker RSS")


def exercise(args):
    from cupti_events import capture_cupti
    from inputs import save
    import query
    from storage import verify_storage

    job = "gpuab"
    sources, source, _, (begin, end) = capture_cupti(Path("/data"), args.archive, job)
    targets = [
        event["id"]
        for events in sources.values()
        for event in events
        if event.get("activity", {}).get("activity_kind") == "cuda_kernel"
        or event.get("synchronization", {}).get("action") == "CUDA_EVENT_GATE"
    ]
    if len(targets) < args.width or begin - 210_000_000 <= time.time_ns() - 86400 * 10**9:
        raise ValueError("insufficient targets or original time outside Query retention")
    query.OUT.mkdir()
    query.configure(job, sources)
    with (query.KEYS / "graph-worker.yaml").open("a") as config:
        config.write(
            "\ntask_concurrency: 4\nslot_refill: true\nread_coalesce_enabled: true\n"
            "read_coalesce_max_inflight: 4\ncost_scheduling: {enabled: true}\n"
        )
    save(
        query.OUT / "plan.json",
        dict(
            **vars(args),
            source=source,
            task_concurrency=4,
            binary_sha256=hashlib.sha256(Path(query.BINARY).read_bytes()).hexdigest(),
        ),
    )
    rows = []
    with ExitStack() as stack, (query.OUT / "timeline.jsonl").open("x") as log:

        def record(kind, **payload):
            print(
                json.dumps(dict(kind=kind, recorded_ns=time.monotonic_ns(), **payload)), file=log, flush=True
            )

        for attempt in (0, 1):
            collector = query.start(stack, "collector")
            if not attempt:
                query.start(stack, "query")
            start = time.monotonic_ns()
            if query.push(sources) != source["events"]:
                raise ValueError("incorrect acknowledged event count")
            record("push", attempt=attempt, elapsed_ns=time.monotonic_ns() - start, events=source["events"])
            storage = query.OUT / f"ingest-{attempt}"
            storage.mkdir()
            verify_storage(sources, storage, identities_only=True)
            if not attempt:
                terminate(collector)
                record("collector_killed")
        before, after = [
            sorted((query.OUT / f"ingest-{n}/storage.jsonl").read_bytes().splitlines()) for n in (0, 1)
        ]
        if before != after:
            raise ValueError("persisted bytes changed after Collector replay")

        client = query.Query()
        worker = query.start(stack, "graph-worker")
        warmup = query.OUT / "warmup"
        warmup.mkdir()
        first = dict(
            job_id=job, target=targets[0], begin_ns=str(begin - 210_000_000), end_ns=str(end + 99_999_999)
        )
        path = client.submit(first, warmup)
        doc = client.poll(path, warmup, worker)
        check_report(doc, targets[0], source["events"])
        record("warmup_visible", path=path)
        worker.send_signal(signal.SIGSTOP)
        record("worker_paused")
        for wave in range(args.waves):
            pending = []
            for slot in range(args.width):
                i = wave * args.width + slot
                target = targets[i % len(targets)]
                # Keep all source timestamps unchanged. Shift only the request bound after a full target cycle.
                body = dict(
                    job_id=job,
                    target=target,
                    begin_ns=str(begin - 210_000_000),
                    end_ns=str(end + 100_000_000 + i // len(targets)),
                )
                folder = query.OUT / f"request-{i:04}"
                folder.mkdir()
                started = time.monotonic_ns()
                path = client.submit(body, folder)
                if wave == 0:
                    queued = client.request(path, folder / "pending.json")
                    if queued["status"] != "QUEUED":
                        raise ValueError("missing queued request before restart")
                record("submitted", wave=wave, path=path, start_ns=started)
                pending.append((path, folder, target, started))
            if wave == 0:
                terminate(worker)
                record("worker_killed")
                worker = query.start(stack, "graph-worker")
                record("worker_replaced")
            for path, folder, target, started in pending:
                doc = client.poll(path, folder, worker)
                visible = time.monotonic_ns()
                check_report(doc, target, source["events"])
                row = dict(
                    wave=wave,
                    path=path,
                    start_ns=started,
                    visible_ns=visible,
                    status=doc["status"],
                    revision=doc["graph_revision"],
                    target=target,
                    worker_rss_kib=worker_rss_kib(worker),
                )
                rows.append(row)
                record("published", **row)
            if wave in (0, args.waves - 1):
                path, folder, target, _ = pending[0]
                nodes = client.export(path, rows[-args.width]["revision"], folder)
                if sum(n.get("event") == {k: str(v) for k, v in target.items()} for n in nodes) != 1:
                    raise ValueError("missing or duplicate graph target")
            print("published", len(rows), flush=True)
        report = summarize(rows, args.waves, args.width)
        report.update(
            scope="isolated_process_recovery", worker_peak_sampled_kib=max(r["worker_rss_kib"] for r in rows)
        )
        save(query.OUT / "result.json", report)
        print(json.dumps(report), flush=True)


if __name__ == "__main__":
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("archive")
    parser.add_argument("--waves", type=int, default=32, choices=range(2, 129))
    parser.add_argument("--width", type=int, default=4, choices=range(1, 5))
    exercise(parser.parse_args())
