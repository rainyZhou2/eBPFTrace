"""Reconcile raw arm data, agent session IDs and target-side observations."""

import argparse
import csv
import json
from pathlib import Path

from host_session import save
from pairs import latency, summary


def read(path):
    return json.loads(path.read_bytes())


def review_pairs(path):
    plan = read(path / "plan.json")
    rows = [json.loads(line) for line in (path / "trials.jsonl").read_text().splitlines()]
    schedule = [(i, mode) for i, pair in enumerate(plan["schedule"]) for mode in pair]
    if [(r["pair"], r["mode"]) for r in rows] != schedule:
        raise ValueError("trial sequence does not match preregistration")
    table = []
    for row in rows:
        name = f"{row['pair']:03}-{row['mode']}"
        if row["path"] != name:
            raise ValueError("mismatched arm directory")
        arm = path / name
        if read(arm / "trial.json") != {k: v for k, v in row.items() if k not in ("pair", "path")}:
            raise ValueError("trial and JSONL disagree")
        samples = row["samples"]
        if len(samples) != plan["seconds"] + 1:
            raise ValueError("incomplete resource sampling")
        counts = latency(arm / "rounds.txt", samples[0]["time_ns"], samples[-1]["time_ns"])
        if any(row[key] != value for key, value in counts.items()):
            raise ValueError("recomputed timing mismatch")
        if row["mode"] != "off":
            caps = read(arm / "capabilities.json")
            for sample in samples:
                state = sample["status"]
                keys = ("capture_id", "generation", "job", "config_digest")
                if any(state[k] != caps[k] for k in keys) or state["target_pid"] != row["target_pid"]:
                    raise ValueError("wrong agent or target")
        table.append(
            dict(
                pair=row["pair"],
                mode=row["mode"],
                rounds=row["rounds"],
                rounds_s=row["rounds_s"],
                p99_ms=row["latency_ms"]["99"],
                cpu_cores=row.get("resource", {}).get("cpu_cores"),
                rss_bytes=row.get("resource", {}).get("rss_bytes"),
            )
        )
    result = summary(rows, plan["seed"])
    if result != read(path / "summary.json"):
        raise ValueError("recomputed comparison mismatch")
    with (path / "arms.csv").open("w", newline="") as fp:
        writer = csv.DictWriter(fp, fieldnames=table[0].keys())
        writer.writeheader()
        writer.writerows(table)
    return result


def wait_matches(timeline, analysis):
    return match_intervals(
        timeline,
        (
            wait
            for window in analysis["windows"]
            for observation in window["observations"]
            if (wait := observation.get("original_wait")) and wait["kind"] == "OFF_CPU_BLOCKED"
        ),
    )


def match_intervals(timeline, observed):
    # Require a one-to-one identity match and interval overlap, not a single nearest timestamp.
    waits = {}
    for wait in observed:
        key = (int(wait["pid"]), int(wait["tid"]), int(wait["start_ns"]), int(wait["end_ns"]))
        if key[2] >= key[3] or waits.setdefault(key, wait["evidence_id"]) != wait["evidence_id"]:
            raise ValueError("conflicting or empty wait interval")
    results = []
    assigned = set()
    for phase in timeline:
        if phase["name"] != "lock_contention":
            continue
        offset = phase["wall_start_ns"] - phase["start_ns"]
        for tid, start, end in phase["lock_waits"]:
            if start >= end:
                raise ValueError("empty reference interval")
            candidates = []
            for key in waits:
                pid, actor, begin, finish = key
                if (pid, actor) != (phase["pid"], tid) or key in assigned:
                    continue
                overlap = min(finish, end + offset) - max(begin, start + offset)
                if overlap >= 0.90 * (end - start) and overlap >= 0.90 * (finish - begin):
                    candidates.append(key)
            row = dict(
                pid=phase["pid"],
                tid=tid,
                reference_ns=end - start,
                candidate_count=len(candidates),
                observed_ns=None,
                evidence_ref=None,
            )
            if len(candidates) == 1:
                key = candidates[0]
                assigned.add(key)
                row.update(observed_ns=key[3] - key[2], evidence_ref=waits[key])
            results.append(row)
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pairs", nargs="+", type=Path, default=[])
    parser.add_argument("--faults", type=Path)
    options = parser.parse_args()
    for path in options.pairs:
        print(path, review_pairs(path).keys())
    if options.faults:
        root = options.faults
        result = wait_matches(read(root / "timeline.json"), read(root / "snapshot.analysis.json"))
        save(root / "lock-matches.json", result)
        print("lock target matches", sum(x["observed_ns"] is not None for x in result), "of", len(result))
