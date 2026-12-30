"""Exercise a fixed two-agent CPU workload through the private Compose network."""
import contextlib
import json
import os
from pathlib import Path
import re
import time

from etrace_flight_recorder import EventSender
from etrace_latency import BufferedLatencySender
from scale_client import api, metrics, query_storage, ready, until, verify_input
from scale_metrics import ScaleRun


allow_yield = os.environ.get("SCALE_ALLOW_YIELD", "0") == "1"
retry_budget_ms = int(os.environ.get("SCALE_RETRY_BUDGET_MS", "0")) or None
if retry_budget_ms is not None and (not allow_yield or not 1 <= retry_budget_ms <= 250):
    raise ValueError("invalid scale retry budget")
rows = int(os.environ["SCALE_ROWS"])
trials = int(os.environ["SCALE_TRIALS"])
windows = int(os.environ["SCALE_WINDOWS"])
layout = os.environ.get("SCALE_LAYOUT", "shared")
if layout not in ("shared", "disjoint"):
    raise ValueError("unknown scale layout")
worker_concurrency = int(os.environ.get("SCALE_WORKER_CONCURRENCY", "1"))
worker_batch_limit = int(os.environ.get("SCALE_WORKER_BATCH_LIMIT", "8"))
receive_batch = int(os.environ.get("SCALE_RECEIVE_BATCH", "1"))
burst = os.environ.get("SCALE_BUFFERED_BURST", "0") == "1"
if burst and allow_yield:
    raise ValueError("the buffered burst has its own delivery policy")
run = ScaleRun(rows, trials, windows, buffered_burst=burst)


def submit_burst(begin):
    with contextlib.ExitStack() as stack:
        streams = [stack.enter_context(BufferedLatencySender(f"/sockets/a{i}.sock", job_id="training-1",
                                                             clock_error_ns=1, capacity=8192)) for i in range(2)]
        admitted = 0
        for i in range(rows):
            stamp = begin + i * 1000 + 10
            admitted += streams[i % 2].submit("TTFT", stamp, stamp + 500)
    stats = [s.stats() for s in streams]
    counts = {key: sum(getattr(s, key) for s in stats) for key in
              ("submitted", "sent", "dropped", "queue_full", "expired", "failed", "cancelled",
               "receipt_errors", "pending", "frames", "retries")}
    counts.update(admitted=admitted, peak_queued=max(s.peak_queued for s in stats))
    if (admitted != rows or not all(s.frames for s in stats) or counts["sent"] != rows
            or counts["pending"] or counts["dropped"] or counts["receipt_errors"]):
        raise RuntimeError(f"incomplete buffered burst {counts}")
    return counts


def at_server(begin, end):
    sql = ("SELECT uniqExact(tuple(source,sequence)), max(received_ns), sum(length(data)), uniqExact(host) "
           "FROM etrace.causality_events_v1 WHERE tenant='isolated' AND job='training-1' "
           f"AND event_time >= {begin} AND event_time < {end} AND capability=0")
    count, last, size, hosts = map(int, query_storage(sql).split())
    if count > rows:
        raise AssertionError("unexpected extra facts in the measured window")
    return (last, size) if count == rows and hosts == 2 else None


def sample(index):
    before = metrics("worker", 9434)
    agents = [metrics(f"agent{i}", 9431) for i in range(2)]
    started = time.time_ns()
    batches = windows if layout == "disjoint" else 1
    per_batch = windows // batches
    ranges = []
    for index_in_batch in range(batches):
        begin = started - 1_000_000_000 + index_in_batch * rows * 1000
        ranges.append((begin, begin + rows * 1000))
    details = {}
    if burst:
        counts = submit_burst(ranges[0][0])
        details["buffered_burst"] = counts
        retries = counts["retries"]
    else:
        with contextlib.ExitStack() as stack:
            senders = [[stack.enter_context(EventSender(f"/sockets/a{i}.sock", job_id="training-1",
                                                        clock_error_ns=1)) for i in range(2)] for _ in ranges]
            for i in range(rows):
                for j, (begin, _) in enumerate(ranges):
                    stamp = begin + i * 1000 + 10
                    if not senders[j][i % 2].emit_latency("TTFT", stamp, stamp + 500, allow_yield=allow_yield,
                                                           retry_budget_ms=retry_budget_ms):
                        raise RuntimeError(f"socket backpressure at window {j}, input {i}")
                    if (i * batches + j + 1) % 10 == 0:
                        time.sleep(.002)
            retries = sum(sender.delivery_retries for group in senders for sender in group)
            assert not any(sender.dropped for group in senders for sender in group)
    size = 0
    requests = []
    for begin, end in ranges:
        arrival, received = until(lambda: at_server(begin, end))
        size += received
        targets = api(f"targets?job_id=training-1&begin_ns={end-per_batch*1000}&end_ns={end}")["targets"]
        assert len(targets) == per_batch, targets
        for target in targets:
            payload = dict(job_id="training-1", begin_ns=str(begin), end_ns=str(end), target=target["event"])
            requests.append((payload, arrival))
    submit = time.time_ns()
    pending = {}
    submitted = {}
    arrivals = {}
    periods = {}
    for request, arrival in requests:
        sent = time.time_ns()
        result = api("diagnoses", request)
        if not re.fullmatch("[0-9a-f]{64}", result["id"]):
            raise ValueError("invalid diagnosis id")
        submitted[result["id"]] = sent
        pending[result["id"]] = request["target"]
        arrivals[result["id"]] = arrival
        periods[result["id"]] = (int(request["begin_ns"]), int(request["end_ns"]))
    assert len(pending) == windows
    visible = {}
    accepted = {}
    statuses = {}

    def progress():
        # Share the 20 requests/s query budget across all outstanding targets.
        for offset, (key, target) in enumerate(list(pending.items())):
            if offset:
                time.sleep(.05)
            answer = api("diagnoses/" + key)
            if answer["status"] == "QUEUED":
                continue
            assert answer["status"] in ("COMPLETE", "PARTIAL") and answer["target"] == target, answer
            coverage = answer["coverage"]
            assert not answer["truncated"] and int(answer["graph_revision"]) == 1, answer
            assert not any(int(coverage[k]) for k in ("conflicting_ids", "rejected_events", "sources_with_gaps")), coverage
            statuses[key] = answer["status"]
            accepted[key] = int(coverage["accepted_events"])
            visible[key] = (time.time_ns() - arrivals[key]) / 1e6
            del pending[key]
        return not pending

    until(progress)
    ids = ",".join(f"'{key}'" for key in submitted)
    sql = ("SELECT id, min(cutoff), uniqExact(tuple(input_hash,data)) "
           "FROM etrace.causality_diagnoses_v1 WHERE tenant='isolated' AND kind=2 AND revision=1 "
           f"AND id IN ({ids}) GROUP BY id")
    poll_delay = {}
    snapshots = {}
    for line in query_storage(sql).splitlines():
        key, cutoff, variants = line.split()
        assert int(variants) == 1 and int(cutoff) >= submitted[key], line
        poll_delay[key] = (int(cutoff) - submitted[key]) / 1e6
        snapshots[key] = verify_input("training-1", *periods[key], int(cutoff), rows, accepted[key])
    assert poll_delay.keys() == submitted.keys()
    phases = ("input", "solver", "persist")

    def collected():
        after = metrics("worker", 9434)
        for phase in phases:
            key = "etrace_worker_" + phase + "_seconds_count"
            if after.get(key, 0) - before.get(key, 0) < windows:
                return None
        return after

    after = until(collected)
    stage = {}
    for phase in phases:
        prefix = "etrace_worker_" + phase + "_seconds_"
        count = after.get(prefix + "count", 0) - before.get(prefix + "count", 0)
        total = after.get(prefix + "sum", 0) - before.get(prefix + "sum", 0)
        stage[phase] = {"observations": count, "total_ms": round(total * 1000, 3)}
        assert count >= windows, (phase, count)
    delta = 0
    for i in range(2):
        current = metrics(f"agent{i}", 9431)
        key = "etrace_agent_fact_payload_bytes_total"
        delta += current[key] - agents[i][key]
        assert current.get("etrace_agent_fact_gaps_total", 0) == agents[i].get("etrace_agent_fact_gaps_total", 0)
    last = max(arrivals.values())
    assert started <= min(arrivals.values()) <= last <= submit and delta > 0
    arrivals_ms = [visible[k] for k in submitted]
    elapsed_ms = [visible[k] + (arrivals[k] - started) / 1e6 for k in submitted]
    run.record(ranges[0][0], ranges[-1][1], arrivals_ms, elapsed_ms, retries)
    print(json.dumps(dict(trial=index, begin_ns=ranges[0][0], end_ns=ranges[-1][1], rows=rows, windows=windows, layout=layout,
                          allow_yield=allow_yield, retry_budget_ms=retry_budget_ms, delivery_retries=retries,
                          worker_batch_limit=worker_batch_limit, worker_concurrency=worker_concurrency,
                          receive_batch=receive_batch,
                          statuses=[statuses[k] for k in submitted],
                          **details, total_rows=rows*batches, input_bytes=size, payload_bytes=delta,
                          capability_rows=[snapshots[k] for k in submitted],
                          ingestion_ms=(last-started)/1e6, submission_lag_ms=(submit-last)/1e6,
                          worker=stage, submit_to_poll_ms=[poll_delay[k] for k in submitted],
                          arrival_to_query_ms=arrivals_ms, end_to_end_ms=elapsed_ms)), flush=True)


until(lambda: all(Path(f"/sockets/a{i}.sock").is_socket() for i in range(2)))
until(ready)
for i in range(trials):
    sample(i)
summary = run.summary()
summary["receive_batch"] = receive_batch
summary["worker_concurrency"] = worker_concurrency
summary["worker_batch_limit"] = worker_batch_limit
print(json.dumps(summary))
if summary["p95_ms"] > 5000:
    raise SystemExit("arrival-to-query gate failed")
