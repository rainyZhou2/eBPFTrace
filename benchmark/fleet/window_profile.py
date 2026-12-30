"""Verify archived two-Agent 200-window records and reproduce their latency gates."""
import argparse
import json
import math
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "test/e2e/causality"))
from scale_metrics import ScaleRun


def count(value):
    if type(value) is not int or value < 0:
        raise ValueError("invalid counter")
    return value


def duration_ms(value):
    if type(value) not in (int, float) or not 0 <= value < 1e12:
        raise ValueError("invalid duration")
    return value


def validate_burst(state, retries):
    for name in ("submitted", "admitted", "sent"):
        if count(state[name]) != 10000:
            raise ValueError("incomplete burst")
    for name in ("dropped", "queue_full", "expired", "failed", "cancelled", "pending", "receipt_errors"):
        if count(state[name]):
            raise ValueError("loss or incomplete drain")
    if (count(state["retries"]) != retries or not 1 <= count(state["peak_queued"]) <= 8192
            or not 158 <= count(state["frames"]) <= 10000):
        raise ValueError("invalid burst accounting")


def measure(rows):
    if len(rows) != 200:
        raise ValueError("expected exactly 200 completed trials")
    burst = "buffered_burst" in rows[0]
    run = ScaleRun(10000, 200, 1, buffered_burst=burst)
    paced = not burst
    receive_batch = count(rows[0].get("receive_batch", 1))
    concurrency = count(rows[0].get("worker_concurrency", 1))
    batch_limit = count(rows[0].get("worker_batch_limit", 8))
    if not 1 <= receive_batch <= 16 or not 1 <= concurrency <= 4 or batch_limit not in (8, 32):
        raise ValueError("invalid receive or worker settings")
    for i, row in enumerate(rows):
        if (count(row["trial"]) != i or count(row["rows"]) != 10000 or count(row["total_rows"]) != 10000
                or count(row["windows"]) != 1 or row["layout"] != "shared"
                or count(row["end_ns"]) - count(row["begin_ns"]) != 10000000
                or ("buffered_burst" in row) != burst or row["allow_yield"] is not paced
                or row["retry_budget_ms"] != (None if burst else 200)):
            raise ValueError(f"unexpected trial or profile at index {i}")
        if (count(row.get("receive_batch", 1)) != receive_batch
                or count(row.get("worker_concurrency", 1)) != concurrency
                or count(row.get("worker_batch_limit", 8)) != batch_limit):
            raise ValueError("mixed receive or worker settings")
        retries = count(row["delivery_retries"])
        if burst:
            validate_burst(row["buffered_burst"], retries)
        snapshots, = row["capability_rows"]
        count(snapshots)
        arrival, = row["arrival_to_query_ms"]
        elapsed, = row["end_to_end_ms"]
        poll, = row["submit_to_poll_ms"]
        ingestion = duration_ms(row["ingestion_ms"])
        lag = duration_ms(row["submission_lag_ms"])
        if (duration_ms(poll) + lag > duration_ms(arrival) + 1e-6 or
                not math.isclose(ingestion + arrival, duration_ms(elapsed), rel_tol=0, abs_tol=1e-6)):
            raise ValueError(f"inconsistent trial clocks at index {i}")
        run.record(row["begin_ns"], row["end_ns"], [arrival], [elapsed], retries)
    result = run.summary()
    result.update(receive_batch=receive_batch, worker_concurrency=concurrency, worker_batch_limit=batch_limit,
                  passed_5s_gate=result["p95_ms"] <= 5000,
                  target_met=None if burst else result["p95_ms"] <= 1400)
    return result


def read(path):
    rows = []
    with path.open("rb") as stream:
        while line := stream.readline(65537):
            if len(line) > 65536 or len(rows) >= 200:
                raise ValueError("oversized archive")
            rows.append(json.loads(line))
    return measure(rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("samples", type=Path)
    args = parser.parse_args()
    try:
        report = read(args.samples)
    except (ValueError, KeyError, IndexError, TypeError, OSError, RecursionError) as error:
        parser.error(str(error))
    print(json.dumps(report, allow_nan=False))
    return int(not report["passed_5s_gate"] or report["target_met"] is False)


if __name__ == "__main__":
    sys.exit(main())
