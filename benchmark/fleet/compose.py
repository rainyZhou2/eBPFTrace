"""Exercise two independent jobs on the private causality Compose network."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import asdict
import json
import os
from pathlib import Path
import re
import time

from etrace_flight_recorder import EventSender
from etrace_latency import BufferedLatencySender
from open_loop import generate, validate
from scale_client import api, query_storage, ready, until, verify_input

JOBS = ("training-1", "training-2")
POLL_MS = 125


def emit(**fields):
    print(json.dumps(fields, allow_nan=False), flush=True)


def observe(index, begin, rows, stages):
    job = JOBS[index]
    end = begin + rows * 1000

    def received():
        sql = ("SELECT uniqExact(tuple(source,sequence)), max(received_ns), uniqExact(host), any(host) "
               "FROM etrace.causality_events_v1 WHERE tenant='isolated' AND capability=0 "
               f"AND job='{job}' AND event_time >= {begin} AND event_time < {end}")
        count, last, hosts, host = query_storage(sql).rstrip("\n").split("\t")
        if int(count) > rows or (int(count) and (int(hosts) != 1 or host != f"node-{index}")):
            raise ValueError("unexpected facts or host")
        return int(last) if int(count) == rows else None

    arrival = until(received)
    stages.update(last_received_ns=arrival, facts_observed_ns=time.time_ns())
    targets = api(f"targets?job_id={job}&begin_ns={end-1000}&end_ns={end}")["targets"]
    if len(targets) != 1:
        raise ValueError("unexpected target count")
    target = targets[0]["event"]
    stages["submitted_ns"] = time.time_ns()
    key = api("diagnoses", dict(job_id=job, begin_ns=str(begin), end_ns=str(end), target=target))["id"]
    if not re.fullmatch("[0-9a-f]{64}", key):
        raise ValueError("invalid diagnosis identity")

    def visible():
        report = api("diagnoses/" + key)
        return report if report["status"] != "QUEUED" else None

    report = until(visible, POLL_MS / 1000)
    stages["query_observed_ns"] = time.time_ns()
    coverage = report["coverage"]
    if (report["status"] not in ("COMPLETE", "PARTIAL") or report["target"] != target or report["truncated"]
            or int(report["graph_revision"]) != 1 or int(coverage["accepted_events"]) < rows
            or any(int(coverage[k]) for k in ("sources_with_gaps", "conflicting_ids", "rejected_events"))):
        raise ValueError("invalid diagnosis or incomplete capture")
    sql = ("SELECT min(cutoff), uniqExact(tuple(input_hash,data)) FROM etrace.causality_diagnoses_v1 "
           f"WHERE tenant='isolated' AND kind=2 AND id='{key}' AND revision=1")
    cutoff, variants = map(int, query_storage(sql).split())
    stamps = [arrival, stages["facts_observed_ns"], stages["submitted_ns"], cutoff, stages["query_observed_ns"]]
    if variants != 1 or stamps != sorted(stamps):
        raise ValueError("inconsistent revision or clock order")
    snapshots = verify_input(job, begin, end, cutoff, rows, int(coverage["accepted_events"]))
    stages.update(capability_snapshots=snapshots, cutoff_ns=cutoff, arrival_to_query_ms=(stamps[-1]-arrival)/1e6,
                  submission_to_cutoff_ms=(cutoff-stamps[2])/1e6, diagnosis_status=report["status"])


def sample(trial, rows, rate, capacity, max_age_ms):
    factory = BufferedLatencySender if capacity else EventSender
    options = dict(capacity=capacity, max_age_ms=max_age_ms) if capacity else {}
    with ExitStack() as stack:
        writers = [stack.enter_context(factory(f"/sockets/a{i}.sock", job_id=job, clock_error_ns=1, **options))
                   for i, job in enumerate(JOBS)]
        start = time.time_ns()
        begin = start - 10**9

        def bind(sender):
            publish = sender.submit if capacity else sender.emit_latency

            def send(seq):
                t = begin + seq * 1000 + 10
                return publish("TTFT", t, t + 500)
            return send

        counters = generate(rows, rate, [bind(sender) for sender in writers])
        finish = time.time_ns()
    counters["drained_ns"] = time.time_ns()
    if capacity:
        counters["enqueue_cost"] = counters.pop("send_cost")
        for job, writer in zip(counters["jobs"], writers):
            stats = writer.stats()
            if (stats.pending or stats.submitted != job["attempted"] or stats.queue_full != job["dropped"]
                    or stats.sent + stats.dropped != job["attempted"]):
                raise ValueError("inconsistent queue accounting")
            job.update(admitted=job["sent"], dropped=stats.dropped, **asdict(stats))
        counters["sent"] = sum(job["sent"] for job in counters["jobs"])
    else:
        for job, writer in zip(counters["jobs"], writers):
            job["receipt_errors"] = writer.receipt_errors
    emit(kind="generation", trial=trial, start_ns=start, finish_ns=finish, begin_ns=begin, **counters)
    success = counters["schedule_within_tolerance"] is not False

    def measure(i):
        stages = {}
        reason = None
        if counters["jobs"][i]["sent"] != rows:
            reason = "incomplete_generation"
        elif counters["jobs"][i]["receipt_errors"]:
            reason = "stream_receipt_failure"
        elif capacity and os.environ.get("FLEET_SHARED_PID") == "1" and not counters["jobs"][i]["frames"]:
            reason = "missing_latency_frames"
        else:
            try:
                observe(i, begin, rows, stages)
            except (OSError, KeyError, ValueError, TypeError) as error:
                reason = type(error).__name__
        return dict(kind="window", trial=trial, job=JOBS[i], stages=stages, error=reason)

    with ThreadPoolExecutor(max_workers=len(JOBS)) as pool:
        for measurement in pool.map(measure, range(len(JOBS))):
            emit(**measurement)
            success &= measurement["error"] is None
    return success


def main():
    rows, rate, trials = (int(os.environ[key]) for key in ("FLEET_ROWS", "FLEET_RATE", "FLEET_TRIALS"))
    capacity = int(os.environ.get("FLEET_QUEUE_CAPACITY", 0))
    max_age_ms = int(os.environ.get("FLEET_MAX_AGE_MS", 0)) or None
    if max_age_ms is not None and (not capacity or not 1 <= max_age_ms <= 1000):
        raise ValueError("invalid queue deadline")
    validate(rows, rate, len(JOBS))
    if not 1 <= trials <= 200 or not 0 <= capacity <= 65536:
        raise ValueError("invalid fleet trial count or queue capacity")
    emit(kind="manifest", schema="etrace.benchmark.fleet/v1", jobs=JOBS, rows_per_job=rows, trials=trials,
         mode="open_loop" if rate else "saturation", rate=rate, planned=2 * rows * trials,
         environment="isolated_compose", receive_batch=int(os.environ["FLEET_RECEIVE_BATCH"]),
         clock="shared_linux_vm", poll_ms=POLL_MS, queue_capacity=capacity, max_age_ms=max_age_ms,
         shared_pid=os.environ.get("FLEET_SHARED_PID") == "1")
    until(lambda: all(Path(f"/sockets/a{i}.sock").is_socket() for i in range(2)))
    until(ready)
    failures = sum(not sample(i, rows, rate, capacity, max_age_ms) for i in range(trials))
    emit(kind="summary", trials=trials, failed_trials=failures, release_eligible=False)
    return int(bool(failures))


if __name__ == "__main__":
    raise SystemExit(main())
