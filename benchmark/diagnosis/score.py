"""Score pinned diagnostic windows without granting the solver access to controller labels."""
import argparse
import hashlib
import json
import math
from pathlib import Path
import random
import statistics


def digest(path):
    value = hashlib.sha256()
    with path.open("rb") as data:
        for block in iter(lambda: data.read(65536), b""):
            value.update(block)
    return value.hexdigest()


def check_file(path, limit=256 << 20):
    if path.is_symlink() or not path.is_file() or path.stat().st_size > limit:
        raise ValueError("invalid artifact size or path")


def metadata(path):
    check_file(path, 8 << 20)
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError("invalid metadata")
    return data


def read_rows(path):
    check_file(path)
    with path.open(encoding="utf-8") as stream:
        while line := stream.readline((8 << 20) + 1):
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


def bootstrap(values, seed):
    """Take one differential per independently randomized run."""
    if not values:
        return None
    if len(values) > 1024:
        raise ValueError("too many bootstrap samples")
    rng = random.Random(seed)
    estimates = [statistics.fmean(rng.choices(values, k=len(values))) for _ in range(2000)]
    estimates.sort()
    return [estimates[49], estimates[-50]]


def integer(value, minimum=0):
    if isinstance(value, str) and len(value) <= 20:
        magnitude = value.removeprefix("-") if minimum < 0 else value
        if magnitude.isascii() and magnitude.isdecimal():
            value = int(value)
    if type(value) is not int or not minimum <= value < 1 << 63:
        raise ValueError("invalid integer")
    return value


def holdout_check(record, baseline, prediction, evaluation_run, *, bootstrap_seed=0x455452414345):
    """Recompute measurement gates using raw run pairs from the pinned controller input."""
    ids = {evaluation_run}
    training_blocks = set()
    counts = {}
    for split in ("training", "holdout"):
        samples = record[split]
        if not isinstance(samples, list) or len(samples) > 128:
            raise ValueError("invalid holdout split")
        controls, differences = [], []
        for run in samples:
            run_id, block = run["run_id"], run["time_block"]
            if (not isinstance(run_id, str) or not run_id or run_id in ids or not isinstance(block, str)
                    or not block or (split == "holdout" and block in training_blocks)):
                raise ValueError("non-independent runs")
            ids.add(run_id)
            if split == "training":
                training_blocks.add(block)
            if type(run["warmup"]) is not bool or not isinstance(run["discard_reason"], str):
                raise ValueError("invalid holdout exclusions")
            if run["warmup"] or run["discard_reason"]:
                continue
            integer(run["unmonitored_ns"], 1)
            control = integer(run["control_ns"], 1)
            controls.append(control)
            differences.append(control - integer(run["scenario_ns"]))
        if len(controls) < 5:
            raise ValueError("missing independent holdout")
        counts[split] = len(controls)
        if 10 * abs(integer(baseline, 1) * len(controls) - sum(controls)) > sum(controls):
            raise ValueError("baseline error")
    noise = max(integer(record["resolution_ns"], 1), 2 * integer(record["clock_error_ns"]), integer(record["noise_ns"]))
    effect = statistics.fmean(differences)
    if abs(effect) <= noise:
        raise ValueError("indistinguishable_from_noise")
    bounds = bootstrap(differences, bootstrap_seed)
    if bounds[0] <= 0 <= bounds[1]:
        raise ValueError("holdout interval crosses zero")
    if prediction * effect <= 0:
        raise ValueError("direction mismatch")
    if 10 * abs(prediction * len(differences) - sum(differences)) > abs(sum(differences)):
        raise ValueError("delta error")
    rounded = (abs(sum(differences)) * 2 + len(differences)) // (len(differences) * 2)
    return dict(ci95_ns=bounds, delta_ns=rounded if effect > 0 else -rounded, noise_ns=noise, **counts)


def canonical_digest(data):
    return hashlib.sha256(json.dumps(data, sort_keys=True, separators=(",", ":"), ensure_ascii=False,
                                     allow_nan=False).encode()).hexdigest()


def validate_domain(domain):
    required = {"device", "topology", "driver", "runtime", "algorithm", "parallelism", "input",
                "concurrency", "scheduler", "cache", "workload", "rank_layout", "batch"}
    if (not isinstance(domain, dict) or not required.issubset(domain) or len(domain) > 32
            or not all(isinstance(v, str) and 0 < len(v.encode()) <= 128
                       for entry in domain.items() for v in entry)):
        raise ValueError("invalid calibration domain")


def verified_prediction(row, simulation, calibration, target):
    if calibration is None:
        raise ValueError("unregistered holdout")
    raw = calibration["record"]
    record = raw["validation"]
    stats = simulation["validation"]
    predicted = integer(simulation["signed_delta_ns"], -(1 << 63))
    validate_domain(record["domain"])
    if (simulation.get("invalidated") or simulation.get("rejection_reasons") or raw["model_version"] != 2
            or simulation["model_version"] != 2 or record["revoked"] is not False
            or simulation["status"] not in ("fixed_dag_prediction", "resource_constrained_prediction", "predicted_regression")
            or not record["approved_by"] or not record["domain"] or simulation["applicability"] != record["domain"]
            or simulation["scenario_key"] != calibration["scenario_key"]
            or simulation["validation_ref"] != canonical_digest(raw)
            or simulation["model_digest"] != canonical_digest([record["rule_version"], record["model"], 2,
                                                              record["domain"], record["snapshot_digest"],
                                                              stats["training_digest"]])
            or integer(raw["revision"]) != row["revision"] or integer(simulation["graph_revision"]) != row["revision"]
            or row["diagnosis_id"] != raw["diagnosis_id"]
            or record["target_source"] != target["source_instance"]
            or integer(record["target_sequence"]) != integer(target["sequence"])
            or integer(record["expires_at_ns"]) <= integer(calibration["evaluated_at_ns"], 1)
            or integer(stats["expires_at_ns"]) != integer(record["expires_at_ns"])
            or any(simulation[k] != record[k] for k in ("snapshot_digest", "rule_version", "expanded_targets_digest", "model"))
            or any(stats[k + "_digest"] != canonical_digest(record[k]) for k in ("training", "holdout"))):
        raise ValueError("prediction scope or validation mismatch")
    low, high = (integer(stats["ci95_" + side + "_ns"], -(1 << 63)) for side in ("lower", "upper"))
    check = holdout_check(record, simulation["predicted_baseline_ns"], predicted, row["run_id"])
    if (low > high or low * predicted <= 0 or high * predicted <= 0
            or any(integer(stats[k + "_runs"]) != check[k] for k in ("training", "holdout"))
            or integer(stats["noise_band_ns"]) != check["noise_ns"]
            or integer(stats["measured_delta_ns"], -(1 << 63)) != check["delta_ns"]
            or any(type(stats[k]) not in (int, float) or not 0 <= stats[k] <= .1
                   for k in ("baseline_relative_error", "delta_relative_error"))):
        raise ValueError("invalid holdout statistics")
    return predicted


def thresholds(stats):
    def check(value, minimum=None, maximum=None):
        if value is None:
            return "MISSING"
        return "FAIL" if ((minimum is not None and value < minimum) or
                          (maximum is not None and value > maximum)) else "PASS"

    return dict(false_confirmations=check(stats["false_confirmations"]["one_sided_upper95"], maximum=.01),
                top1=check(stats["top1"]["rate"], minimum=.85), top3=check(stats["top3"]["rate"], minimum=.95),
                impact_precision=check(stats["impact"]["precision"], minimum=.90),
                impact_recall=check(stats["impact"]["recall"], minimum=.90),
                unknown=check(stats["unknown"]["rate"], maximum=.15),
                safe_degradation=check(stats["safe_degradation"]["rate"], minimum=1),
                diagnosis_p95=check(stats["diagnosis"]["p95_ns"] if stats["diagnosis"]["count"] >= 200
                                    and stats["diagnosis"]["count"] == stats["all"]["total"] else None,
                                    maximum=5_000_000_000),
                prediction_p90=check(stats["predictions"]["p90_absolute_relative_error"], maximum=.10))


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
    latencies = [r["query_latency_ns"] for _, r in rows if r and r.get("query_latency_ns") is not None]
    return dict(all=coverage(rows), above_threshold=coverage([(t, r) for t, r in rows
                                                             if t["duration_ns"] >= threshold_ns]),
                identifiable=coverage(known), labels=sets(rows, "labels"), top1=top(1), top3=top(3),
                roots=sets(rows, "roots"), multi_root=sets([(t, r) for t, r in rows if len(t["roots"]) > 1], "roots"),
                impact=sets(rows, "affected_ranks"), false_confirmations=false, unknown=unknown,
                safe_degradation=degraded, predictions=dict(total=len(tested), accepted=len(accepted),
                    rejected=len(tested) - len(accepted), significant=len(errors),
                    median_absolute_relative_error=statistics.median(errors) if errors else None,
                    p90_absolute_relative_error=percentile(errors, .9)),
                diagnosis=dict(count=len(latencies), p95_ns=percentile(latencies, .95)),
                replay=dict(count=len(performance), p95_ns=percentile(performance, .95)))


def identifier(event):
    return "%s#%d" % (event["source_instance"], int(event["sequence"]))


def observation(row, simulation, target, level, calibration=None):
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
        prediction = verified_prediction(row, simulation, calibration, target)
    return dict(roots=roots, labels=labels, affected_ranks=report.get("affected_ranks"), unknown=unknown,
                prediction=prediction, elapsed_ns=row["elapsed_ns"])


def collect(output, *, allow_incomplete=False):
    manifest = metadata(output / "manifest.json")
    execution_path = output / "execution.json"
    missing_execution = allow_incomplete and not execution_path.exists() and not execution_path.is_symlink()
    execution = {} if missing_execution else metadata(execution_path)
    if not missing_execution and execution.get("events_digest") != manifest["inputs"]["events"]:
        raise ValueError("solver input differs from registered events")
    if (manifest["version"] != 1 or manifest["match"] != ["run_id", "operation_id", "revision"]
            or manifest["time_tolerance_ns"] < 0 or manifest["threshold_ns"] < 0 or manifest["exclusions"]):
        raise ValueError("invalid evaluation policy")
    files = {}
    for name in ("truth", "coverage", "events", "diagnoses", "simulations"):
        path = output / (name + ".jsonl")
        if name in ("truth", "coverage", "events"):
            check_file(path)
            if digest(path) != manifest["inputs"][name]:
                raise ValueError("modified " + name)
        elif allow_incomplete and not path.exists() and not path.is_symlink():
            files[name] = {}
            continue
        files[name] = indexed(path)
    calibrations = {}
    if "calibrations" in manifest["inputs"]:
        path = output / "calibrations.jsonl"
        check_file(path)
        if digest(path) != manifest["inputs"]["calibrations"]:
            raise ValueError("modified calibrations")
        calibrations = indexed(path)
        if set(calibrations) - set(files["truth"]):
            raise ValueError("unregistered calibration")
    cases = files["truth"]
    if (not cases and not allow_incomplete) or sorted(cases) != sorted(manifest["run_ids"]):
        raise ValueError("incomplete truth manifest")
    if any(set(rows) - set(cases) for rows in files.values()):
        raise ValueError("unmatched operation")
    rows, failures = [], []
    for key, truth in cases.items():
        result = None
        reason = None
        try:
            for name, records in files.items():
                if allow_incomplete and key not in records:
                    raise ValueError("missing " + name)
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
            calibration = calibrations.get(key)
            if calibration is not None:
                scope = calibration["record"]["validation"]
                if (calibration["operation_id"] != truth["operation_id"] or scope["tenant"] != window["tenant"]
                        or scope["job_id"] != window["job_id"]):
                    raise ValueError("calibration scope mismatch")
            result = observation(files["diagnoses"][key], files["simulations"][key], window["target"],
                                 truth["level"], calibration)
            if (manifest.get("diagnosis_config") == {"agents": 2, "workers": 1, "events": 10000}
                    and coverage["count"] == 10000):
                timing = files["diagnoses"][key].get("visibility")
                if timing is not None:
                    received = integer(timing["last_required_received_ns"], 1)
                    ready = integer(timing["revision_queryable_ns"], received)
                    if not timing["clock_domain"] or integer(timing["revision"]) != truth["revision"]:
                        raise ValueError("invalid query timing")
                    result["query_latency_ns"] = ready - received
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
        except (ValueError, KeyError, TypeError, AttributeError, OverflowError) as error:
            reason = str(error)
        if reason:
            failures.append(dict(run_id=key, reason=reason))
        rows.append((truth, result))
    return manifest, execution, files, rows, failures


def evaluate(output):
    manifest, execution, files, rows, failures = collect(output)
    cases = files["truth"]
    threshold = manifest["threshold_ns"]
    groups = sorted({t["family"] for t in cases.values()})
    metrics = dict(overall=summarize(rows, threshold), execution=execution, failures=failures, release_eligible=False,
                   hardware_validation=manifest["hardware_validation"],
                   strata={name: summarize([(t, r) for t, r in rows if t["family"] == name], threshold)
                           for name in groups})
    metrics["thresholds"] = thresholds(metrics["overall"])
    metrics["stratum_thresholds"] = {name: thresholds(data) for name, data in metrics["strata"].items()}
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
