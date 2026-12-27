"""Score pinned diagnostic windows without granting the solver access to controller labels."""
import argparse
import hashlib
import json
import math
from pathlib import Path
import statistics


def digest(path):
    value = hashlib.sha256()
    with path.open("rb") as data:
        for block in iter(lambda: data.read(65536), b""):
            value.update(block)
    return value.hexdigest()


def read_rows(path):
    if path.is_symlink() or path.stat().st_size > 256 << 20:
        raise ValueError("invalid artifact size or path")
    with path.open(encoding="utf-8") as stream:
        for line in stream:
            if len(line) > 8 << 20:
                raise ValueError("oversized artifact row")
            row = json.loads(line)
            if not isinstance(row, dict) or not row.get("run_id") or not row.get("operation_id"):
                raise ValueError("missing run or operation identity")
            yield row


def indexed(path):
    rows = {}
    for row in read_rows(path):
        if row["run_id"] in rows:
            raise ValueError("duplicate run in " + path.name)
        rows[row["run_id"]] = row
    return rows


def upper_bound(errors, total):
    """One-sided 95% Clopper-Pearson upper limit, one observation per independent run."""
    if not total:
        return None
    if errors == total:
        return 1.0
    if not errors:
        return -math.expm1(math.log(.05) / total)
    lo, hi = errors / total, 1.0
    for _ in range(54):
        p = (lo + hi) / 2
        log_p, log_q = math.log(p), math.log1p(-p)
        logpmf = (math.lgamma(total + 1) - math.lgamma(errors + 1) - math.lgamma(total - errors + 1)
                  + errors * log_p + (total - errors) * log_q)
        term = math.exp(logpmf)
        cdf = term
        for k in range(errors, 0, -1):
            term *= k / (total - k + 1) * (1 - p) / p
            cdf += term
            if cdf >= .05 or not term:
                break
        if cdf >= .05:
            lo = p
        else:
            hi = p
    return hi


def ratio(a, b):
    return a / b if b else None


def rate(hits, total):
    result = dict(hits=hits, total=total, rate=ratio(hits, total), ci95=None)
    if total:
        z = 1.95996398454
        center = (hits + z * z / 2) / (total + z * z)
        margin = z * math.sqrt(hits * (1 - hits / total) + z * z / 4) / (total + z * z)
        result["ci95"] = [max(0, center - margin), min(1, center + margin)]
    return result


def sets(rows, field):
    tp = fp = fn = cases = 0
    for truth, observed in rows:
        if truth[field] is None:
            continue
        expected = set(truth[field])
        got = set(observed[field] or []) if observed else set()
        tp += len(expected & got)
        fp += len(got - expected)
        fn += len(expected - got)
        cases += 1
    return dict(cases=cases, tp=tp, fp=fp, fn=fn, precision=ratio(tp, tp + fp),
                recall=ratio(tp, tp + fn), f1=ratio(2 * tp, 2 * tp + fp + fn))


def percentile(values, p):
    return sorted(values)[math.ceil(len(values) * p) - 1] if values else None


def summarize(rows, threshold_ns=0):
    def coverage(items):
        matched = sum(result is not None for _, result in items)
        return dict(matched=matched, total=len(items), rate=ratio(matched, len(items)))

    def top(k):
        cases = [(t, r) for t, r in rows if len(t["roots"]) == 1]
        return rate(sum(bool(r and not r["unknown"] and t["roots"][0] in r["roots"][:k])
                        for t, r in cases), len(cases))

    controls = [(t, r) for t, r in rows if t["negative"]]
    wrong = sum(bool(r and (r["roots"] or r["labels"] or r["affected_ranks"])) for _, r in controls)
    false = rate(wrong, len(controls))
    false["one_sided_upper95"] = upper_bound(wrong, len(controls))
    known = [(t, r) for t, r in rows if t["identifiable"]]
    partial = [(t, r) for t, r in rows if not t["identifiable"]]
    unknown = rate(sum(not r or r["unknown"] for _, r in known), len(known))
    degraded = rate(sum(bool(r and r["unknown"] and not r["roots"] and r["prediction"] is None)
                        for _, r in partial), len(partial))
    tested = [(t, r) for t, r in rows if t["measured_delta_ns"] is not None]
    accepted = [(t, r) for t, r in tested if r and r["prediction"] is not None]
    errors = [abs((r["prediction"] - t["measured_delta_ns"]) / t["measured_delta_ns"])
              for t, r in accepted if abs(t["measured_delta_ns"]) > t["noise_ns"]]
    performance = [r["elapsed_ns"] for _, r in rows if r and r.get("elapsed_ns") is not None]
    return dict(all=coverage(rows), above_threshold=coverage([(t, r) for t, r in rows
                                                             if t["duration_ns"] >= threshold_ns]),
                identifiable=coverage(known), labels=sets(rows, "labels"), top1=top(1), top3=top(3),
                roots=sets(rows, "roots"), multi_root=sets([(t, r) for t, r in rows if len(t["roots"]) > 1], "roots"),
                impact=sets(rows, "affected_ranks"), false_confirmations=false, unknown=unknown,
                safe_degradation=degraded, predictions=dict(total=len(tested), accepted=len(accepted),
                    rejected=len(tested) - len(accepted), significant=len(errors),
                    median_absolute_relative_error=statistics.median(errors) if errors else None,
                    p90_absolute_relative_error=percentile(errors, .9)),
                replay=dict(count=len(performance), p95_ns=percentile(performance, .95)))


def identifier(event):
    return "%s#%d" % (event["source_instance"], int(event["sequence"]))


def observation(row, simulation, target, level):
    if "error" in row:
        raise ValueError(row["error"])
    report = row["report"]
    if int(report["graph_revision"]) != row["revision"] or identifier(report["target"]) != identifier(target):
        raise ValueError("solver target or revision mismatch")
    if report["status"] not in ("COMPLETE", "PARTIAL"):
        raise ValueError("solver failed")
    roots = []
    for cause in report["ranked_causes"]:
        path = cause.get("path", [])
        if cause["grade"] == "SEMANTIC" and len(path) >= 2 and identifier(path[-1]) == identifier(target):
            if identifier(cause["event"]) != identifier(path[0]):
                raise ValueError("root path mismatch")
            roots.append(identifier(path[0]))
    labels = []
    for edge in report["edges"]:
        if edge["grade"] == "SEMANTIC":
            name = edge["relation"]
        elif edge["grade"] == "OBSERVED" and edge["reason"] == "verified_cfs_rq_overlap":
            name = edge["reason"]
        else:
            continue
        labels.append(identifier(edge["prerequisite"]) + ">" + identifier(edge["dependent"]) + ":" + name)
    unknown = report["truncated"] or (report["status"] != "COMPLETE" and (level != "OBSERVED" or not labels))
    prediction = simulation.get("signed_delta_ns")
    if prediction is not None:
        prediction = int(prediction)
        validation = simulation.get("validation", {})
        if (not simulation.get("validation_ref") or simulation.get("invalidated")
                or simulation.get("rejection_reasons") or simulation.get("model_version") != 2
                or validation.get("holdout_runs", 0) < 5
                or int(validation.get("ci95_lower_ns", 0)) * int(validation.get("ci95_upper_ns", 0)) <= 0
                or prediction * int(validation.get("ci95_lower_ns", 0)) <= 0):
            raise ValueError("unvalidated prediction")
    return dict(roots=roots, labels=labels, affected_ranks=report.get("affected_ranks"), unknown=unknown,
                prediction=prediction, elapsed_ns=row["elapsed_ns"])


def evaluate(output):
    manifest = json.loads((output / "manifest.json").read_text(encoding="utf-8"))
    execution = json.loads((output / "execution.json").read_text(encoding="utf-8"))
    if execution["events_digest"] != manifest["inputs"]["events"]:
        raise ValueError("solver input differs from registered events")
    manifest["execution"] = execution
    (output / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    if (manifest["version"] != 1 or manifest["match"] != ["run_id", "operation_id", "revision"]
            or manifest["time_tolerance_ns"] < 0 or manifest["threshold_ns"] < 0 or manifest["exclusions"]):
        raise ValueError("invalid evaluation policy")
    files = {}
    for name in ("truth", "coverage", "events", "diagnoses", "simulations"):
        path = output / (name + ".jsonl")
        if name in ("truth", "coverage", "events") and digest(path) != manifest["inputs"][name]:
            raise ValueError("modified " + name)
        files[name] = indexed(path)
    cases = files["truth"]
    if not cases or sorted(cases) != sorted(manifest["run_ids"]):
        raise ValueError("incomplete truth manifest")
    if any(set(rows) - set(cases) for rows in files.values()):
        raise ValueError("unmatched operation")
    rows, failures = [], []
    for key, truth in cases.items():
        result = None
        reason = None
        try:
            for name, records in files.items():
                if key not in records or records[key]["operation_id"] != truth["operation_id"]:
                    raise ValueError("missing or mismatched " + name)
            for name in ("diagnoses", "simulations"):
                item = files[name][key]
                if item["revision"] != truth["revision"]:
                    raise ValueError("revision mismatch")
                if abs(item["time_ns"] - truth["time_ns"]) > manifest["time_tolerance_ns"]:
                    raise ValueError("timestamp outside tolerance")
            window = files["events"][key]["window"]
            coverage = files["coverage"][key]
            if (coverage["transport"] != truth["transport"] or not truth["restored"]
                    or coverage["count"] != len(window["events"]) or window["revision"] != truth["revision"]):
                raise ValueError("transport, restoration or input mismatch")
            result = observation(files["diagnoses"][key], files["simulations"][key], window["target"], truth["level"])
            if set(result["labels"]) != set(truth["labels"]) or set(result["roots"]) != set(truth["roots"]):
                reason = "label or root mismatch"
            if not truth["identifiable"] and (not result["unknown"] or result["prediction"] is not None):
                reason = "unsafe conclusion with missing evidence"
            if truth["affected_ranks"] is not None and set(truth["affected_ranks"]) != set(result["affected_ranks"] or []):
                reason = "impact mismatch"
            actual, predicted = truth["measured_delta_ns"], result["prediction"]
            if predicted is not None and (actual is None or abs(actual) <= truth["noise_ns"]
                                          or actual * predicted <= 0 or abs((predicted - actual) / actual) > .1):
                reason = "unverified prediction or excessive error"
        except (ValueError, KeyError, TypeError) as error:
            reason = str(error)
        if reason:
            failures.append(dict(run_id=key, reason=reason))
        rows.append((truth, result))
    threshold = manifest["threshold_ns"]
    groups = sorted({t["family"] for t in cases.values()})
    metrics = dict(overall=summarize(rows, threshold), failures=failures, release_eligible=False,
                   hardware_validation=manifest["hardware_validation"],
                   strata={name: summarize([(t, r) for t, r in rows if t["family"] == name], threshold)
                           for name in groups})
    (output / "metrics.json").write_text(json.dumps(metrics, indent=2, allow_nan=False) + "\n", encoding="utf-8")
    report = ["# Blind replay", "", "Hardware validation " + manifest["hardware_validation"],
              "", "These results are for offline assessment only. Replay times include CLI startup.",
              "", "Run `python3 benchmark/diagnosis/score.py <experiment-directory>` to recompute.",
              "", "## Results", "", "```json", json.dumps(metrics, indent=2), "```", ""]
    (output / "report.md").write_text("\n".join(report), encoding="utf-8")
    return metrics


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    try:
        results = evaluate(args.output)
    except (ValueError, KeyError, TypeError, OSError) as error:
        parser.error(str(error))
    print(json.dumps(results["overall"], sort_keys=True))
    raise SystemExit(int(bool(results["failures"])))
