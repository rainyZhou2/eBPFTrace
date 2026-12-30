"""Read registered blind runs, optionally comparing two builds on identical inputs."""
import argparse
import json
from pathlib import Path
import statistics

import paired
import score
import shadow


def verdict(checks):
    if "FAIL" in checks:
        return "FAIL"
    return "MISSING" if not checks or "MISSING" in checks else "PASS"


def paired_summary(spec, metrics):
    checks = {}
    for field, limit in (("throughput_loss", .01), ("step_p99_growth", .03)):
        interval = metrics[field]["ci95"]
        checks[field] = ("MISSING" if metrics["matched"] < 30 or metrics["failures"] else
                         "PASS" if interval[1] <= limit else "FAIL")
    return dict(plan_digest=score.canonical_digest(spec), checks=checks,
                **{k: metrics[k] for k in ("registered", "matched", "failures", "throughput_loss", "step_p99_growth")})


def summarize(rows, failures, skip_ids, jobs, threshold):
    stats = score.summarize(rows, threshold)
    controls = [result for truth, result in rows if truth["negative"]]
    # An absent control cannot provide evidence that the solver abstained.
    tested = sum(result is not None for result in controls)
    errors = stats["false_confirmations"]["hits"]
    upper = score.upper_bound(errors, tested)
    stats["false_confirmations"] = dict(score.rate(errors, tested), one_sided_upper95=upper)
    checks = score.thresholds(stats)
    if tested < 299 and not errors:
        checks["false_confirmations"] = "MISSING"
    missing, skipped, failed, completed, unknown = [], [], [], 0, 0
    groups = {}
    for truth, result in rows:
        rid = truth["run_id"]
        if rid in skip_ids:
            skipped.append(rid)
        elif rid in failures:
            if failures[rid] in ("missing diagnoses", "missing simulations"):
                missing.append(rid)
            else:
                failed.append(rid)
        if result:
            completed += 1
            unknown += int(result["unknown"])
        if rid in jobs:
            groups.setdefault(jobs[rid], []).append((truth, result))
    if missing or skipped:
        checks["coverage"] = "MISSING"
        if not completed:
            checks = dict.fromkeys(checks, "MISSING")
    if failed:
        checks["correctness"] = "FAIL"
    macro = {}
    impacts = [score.sets(group, "affected_ranks") for group in groups.values()]
    for key in ("precision", "recall"):
        values = [impact[key] for impact in impacts if impact[key] is not None]
        macro[key] = statistics.fmean(values) if values else None
        macro[key + "_jobs"] = len(values)
    latency = stats["diagnosis"]["p95_ns"]
    return dict(registered=len(rows), completed=completed, unknown=unknown, skipped=len(skipped),
                failed=len(failed), missing=len(missing), negative_controls=len(controls),
                tested_controls=tested, false_confirmation_upper95=upper, impact_macro=macro,
                arrival_to_query_p95_ms=latency / 1e6 if latency is not None else None,
                failures=[dict(run_id=k, reason=failures[k]) for k in failed + missing],
                skipped_ids=skipped, metrics=stats, checks=checks, verdict=verdict(checks.values()))


def _evaluate(directory, paired_directory=None):
    manifest, execution, files, rows, issues = score.collect(directory, allow_incomplete=True)
    failures = {item["run_id"]: item["reason"] for item in issues}
    skipped = {rid for rid, reason in failures.items() if reason == "solver_exit_77"}
    jobs = {rid: (item["window"]["tenant"], item["window"]["job_id"]) for rid, item in files["events"].items()}
    strata = {}
    for truth, result in rows:
        strata.setdefault((truth["family"], truth["transport"]), []).append((truth, result))

    def summary(group):
        return summarize(group, failures, skipped, jobs, manifest["threshold_ns"])

    report = summary(rows)
    breakdown = [dict(family=family, transport=transport, **summary(group))
                 for (family, transport), group in sorted(strata.items())]
    training = paired_summary(*paired.read_measurements(paired_directory)) if paired_directory else None
    limits = [report["verdict"], *(item["verdict"] for item in breakdown)]
    if training and manifest.get("paired_plan_digest") != training["plan_digest"]:
        training["checks"]["registration"] = "MISSING" if "paired_plan_digest" not in manifest else "FAIL"
    limits.append(verdict(training["checks"].values()) if training else "MISSING")
    if (not execution.get("solver_sha256") or manifest["hardware_validation"] != "PASS"
            or manifest.get("source") == "cpu_fixture"):
        limits.append("MISSING")
    if manifest["hardware_validation"] == "FAIL":
        limits.append("FAIL")
    loss = training and training["throughput_loss"]["ci95"]
    report.update(schema="etrace.benchmark.report/v2", scope=manifest.get("topology"),
                  hardware=manifest.get("hardware"), hardware_validation=manifest["hardware_validation"],
                  registration_digest=score.canonical_digest(manifest), ground_truth_ref=manifest["inputs"]["truth"],
                  solver_sha256=execution.get("solver_sha256"), partition_shards=execution.get("partition_shards"),
                  strata=breakdown, paired=training,
                  paired_throughput_loss_upper95=loss[1] if loss else None,
                  verdict=verdict(limits), release_eligible=False)
    observations = {truth["run_id"]: files["diagnoses"][truth["run_id"]]["report"]
                    for truth, result in rows if result is not None}
    return report, observations


def evaluate(directory, paired_directory=None):
    return _evaluate(directory, paired_directory)[0]


def compare(candidate, baseline, paired_directory=None):
    current, left = _evaluate(candidate, paired_directory)
    previous, right = _evaluate(baseline)
    if current["registration_digest"] != previous["registration_digest"]:
        raise ValueError("different registered inputs or evaluation policy")
    changed = sorted(k for k in left.keys() & right.keys() if shadow.compare(right[k], left[k]))
    current["comparison"] = dict(baseline=previous, changed=changed, matched=len(left.keys() & right.keys()),
                                 missing_candidate=sorted(right.keys() - left.keys()),
                                 missing_baseline=sorted(left.keys() - right.keys()))
    if changed or previous["failed"]:
        current["verdict"] = "FAIL"
    if (len(left.keys() & right.keys()) != current["registered"] or not previous["solver_sha256"]
            or current["solver_sha256"] == previous["solver_sha256"]):
        current["verdict"] = verdict([current["verdict"], "MISSING"])
    return current


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("candidate", type=Path)
    parser.add_argument("--baseline", type=Path)
    parser.add_argument("--paired", type=Path)
    args = parser.parse_args()
    try:
        report = (compare(args.candidate, args.baseline, args.paired) if args.baseline
                  else evaluate(args.candidate, args.paired))
        print(json.dumps(report, allow_nan=False, indent=2))
    except (OSError, KeyError, ValueError, TypeError, OverflowError) as error:
        parser.error(str(error))
    return {"PASS": 0, "FAIL": 1, "MISSING": 77}[report["verdict"]]


if __name__ == "__main__":
    raise SystemExit(main())
