# SPDX-License-Identifier: Apache-2.0
"""Recompute a scoped sign-off against a separately pinned approval register."""

import argparse
from collections import Counter
from pathlib import Path
import re
import time

from fault_exercise import collect
from inventory_check import authority
from scale_report import evaluate, requirements
from assurance import (
    cli,
    config,
    digest,
    encoded,
    file_digest,
    identity,
    number,
    parse,
    read,
    require,
    rows,
    save,
    sha,
    token,
)
from score import summarize, thresholds


HOUR = 3600 * 10**9
FILES = {"observer.json", "observations.jsonl", "hours.jsonl", "components.jsonl", "quality.jsonl"}
ROLES = {"sre", "framework", "platform"}
BASE_COMPONENTS = {"cli", "agent", "recorder", "archive", "solver", "compatibility", "packaging"}
REMOTE_COMPONENTS = {"collector", "worker", "query", "operator", "storage"}
ENVIRONMENT_FIELDS = (
    "profile",
    "architecture",
    "kernel",
    "device",
    "driver",
    "cuda",
    "nccl",
    "framework",
    "network",
)


def review_approvals(registry, allocation, closed_ns, result):
    subject = registry["subject"]
    scope = subject["scope"]
    require(
        registry["schema"] == "etrace.production-review/v1" and set(subject["files"]) == FILES,
        "invalid review register",
    )
    for value in subject["files"].values():
        sha(value)
    bound_fields = (
        "run_id",
        "attempt_id",
        "version",
        "mode",
        "scope",
        "observer",
        "binary_digest",
        "config_digest",
        "plan_digest",
        "inventory_digest",
        "workload",
    )
    require(
        set(scope) == {*bound_fields, *ENVIRONMENT_FIELDS, "commit", "environment", "full_agent"},
        "unknown review scope",
    )
    identity(scope, *bound_fields)
    for field in bound_fields:
        require(scope[field] == allocation[field], "approval scope mismatch: " + field)
    require(
        isinstance(scope["commit"], str) and re.fullmatch("[0-9a-f]{40}|[0-9a-f]{64}", scope["commit"]),
        "invalid git revision",
    )
    identity(scope, *ENVIRONMENT_FIELDS)
    require(
        scope["environment"] in ("dedicated_hardware", "production_pilot") and scope["full_agent"] is True,
        "unsupported or synthetic environment",
    )
    for key in ("package_digest", "path_digest", "unknowns_digest", "next_capture_digest"):
        sha(subject[key])
    subject_digest = digest(encoded(subject))
    now = time.time_ns()
    if number(registry["expires_at_ns"], "expiry", closed_ns) <= now:
        result["failures"].append("approval_expired")
    reviewers = {allocation["observer"], allocation["authority"]}
    roles = set()
    for approval in registry["approvals"]:
        role, reviewer = identity(approval, "role", "reviewer")
        require(
            role in ROLES and role not in roles and reviewer not in reviewers,
            "invalid, repeated or non-independent review",
        )
        roles.add(role)
        reviewers.add(reviewer)
        number(approval["approved_ns"], "approval time", closed_ns, now)
        require(sha(approval["subject_digest"]) == subject_digest, "approval subject changed")
        for key in ("package_digest", "path_digest", "unknowns_digest", "next_capture_digest"):
            if sha(approval[key]) != subject[key]:
                result["failures"].append("offline_disagreement:" + role)
        if approval["offline"] is not True or approval["decision"] != "APPROVED":
            result["failures"].append("unapproved:" + role)
    result["missing"].extend("review:" + key for key in sorted(ROLES - roles))
    result.update(subject_digest=subject_digest, reviewers=sorted(roles), scope=scope)
    return digest(encoded(scope))


def check_hours(records, start_ns, stop_ns, hours, node_count, failures, missing):
    require(24 <= hours <= 365 * 24, "unsupported observation duration")
    seen, restarts = set(), set()
    peaks = Counter()
    traffic = Counter()
    limits = {"cpu_millicores": 200, "rss_bytes": 256 << 20, "map_bytes": 64 << 20}
    for row in records:
        index = number(row["hour"], "hour", 0, hours - 1)
        require(
            index not in seen
            and number(row["start_ns"], "start") == start_ns + index * HOUR
            and number(row["end_ns"], "end", 1, stop_ns) == start_ns + (index + 1) * HOUR,
            "duplicate, overlapping or shifted hour",
        )
        seen.add(index)
        if number(row["nodes"], "observed nodes") != node_count:
            missing.append("hourly_census")
        for key in (*limits, "fd", "threads", "disk_bytes", "p99_ns", "queue_depth"):
            value = number(row[key], key, int(key in ("fd", "threads", "p99_ns", "rss_bytes")))
            peaks[key] = max(value, peaks[key])
            if key in limits and value > limits[key]:
                failures.append("hourly_limit:" + key)
        for key in ("raw_bytes", "summary_bytes", "index_bytes", "recovery_bytes", "lost_marked"):
            traffic[key] += number(row[key], key)
        for key in (
            "lost_unmarked",
            "orphaned_plans",
            "unbounded_growth",
            "queue_overruns",
            "business_violations_2min",
            "hard_limit_hits",
        ):
            if number(row[key], key):
                failures.append("stop_expansion:" + key)
        for key in ("process_roll", "host_restart"):
            if row[key] is True:
                restarts.add(key)
    if len(seen) != hours:
        missing.append("hourly_continuity")
    missing.extend(sorted({"process_roll", "host_restart"} - restarts))
    return dict(expected_hours=hours, measured_hours=len(seen), peaks=dict(peaks), accounting=dict(traffic))


def check_components(records, directory, mode, phase, registration, result):
    required = set(BASE_COMPONENTS)
    if phase != "P0":
        required.add("sdk")
    if mode != "local":
        required.update(REMOTE_COMPONENTS)
    require(isinstance(registration, dict) and len(registration) <= 256, "invalid component registration")
    for key, case_digest in registration.items():
        required.add(token(key, "registered component"))
        sha(case_digest)
    result["missing"].extend("registration:" + key for key in sorted(required - registration.keys()))
    matrix = {}
    for row in records:
        key = token(row["component"], "component")
        state = row["status"]
        require(
            key not in matrix and state in ("MEASURED", "FAIL", "MISSING", "UNSUPPORTED", "SYNTHETIC"),
            "duplicate or invalid component",
        )
        count = number(row["registered"], "registered")
        passed = number(row["passed"], "passed", 0, count)
        matrix[key] = dict(status=state, registered=count, passed=passed)
        if state in ("MISSING", "UNSUPPORTED", "SYNTHETIC"):
            matrix[key]["reason"] = token(row["reason"], "reason")
            if state == "UNSUPPORTED":
                result["unsupported"].append(key)
            if key in required:
                result["missing"].append("component:" + key)
            continue
        reference = sha(row["report_digest"])
        raw = read(directory / ("evidence-" + reference), 1 << 20)
        require(digest(raw) == reference, "altered component report")
        report = parse(raw)
        require(
            all(report[k] == row[k] for k in ("scope_digest", "observer", "environment", "component"))
            and report["measured"] is True
            and report.get("synthetic", False) is False,
            "foreign or synthetic component",
        )
        cases = report["cases"]
        require(
            isinstance(cases, dict)
            and len(cases) == count
            and all(
                token(name, "case") and state in ("PASS", "FAIL", "SKIPPED") for name, state in cases.items()
            )
            and sum(s == "PASS" for s in cases.values()) == passed,
            "inconsistent component denominator",
        )
        if key in registration:
            require(digest(encoded(sorted(cases))) == registration[key], "component cases changed")
        matrix[key]["report_digest"] = reference
        if state == "FAIL" or count != passed:
            result["failures"].append("component:" + key)
        if not count:
            result["missing"].append("samples:" + key)
    result["missing"].extend("component:" + key for key in sorted(required - matrix.keys()))
    return matrix


def check_quality(records, phase, registration, failures, missing):
    launches, samples = set(), []
    for row in records:
        launch = token(row["launch_id"], "independent launch")
        require(launch not in launches and row["blind"] is True, "non-independent diagnosis")
        launches.add(launch)
        truth, observed = row["truth"], row["observed"]
        for key in ("negative", "identifiable"):
            require(type(truth[key]) is bool, "invalid truth class")
        for item in (truth, observed):
            if item is None:
                continue
            for key in ("roots", "labels", "affected_ranks"):
                values = item[key]
                if key == "affected_ranks" and values is None:
                    continue
                require(
                    isinstance(values, list)
                    and len(values) <= 1024
                    and all(
                        (isinstance(x, str) and x)
                        or (key == "affected_ranks" and type(x) is int and 0 <= x < 2**32)
                        for x in values
                    )
                    and len(values) == len(set(values)),
                    "invalid diagnosis set",
                )
        if truth["negative"]:
            require(
                not any(truth[key] for key in ("roots", "labels", "affected_ranks")),
                "invalid negative control",
            )
        if observed is not None:
            require(type(observed["unknown"]) is bool, "invalid abstention")
            prediction = observed.get("prediction")
            if prediction is not None:
                number(prediction, "signed prediction", -(2**63))
                failures.append("quality:unverified_prediction")
            observed = {key: observed[key] for key in ("unknown", "roots", "labels", "affected_ranks")}
            observed["prediction"] = prediction
        samples.append(
            (
                dict(truth, duration_ns=number(truth["duration_ns"], "duration"), measured_delta_ns=None),
                observed,
            )
        )
    if digest(encoded(sorted(launches))) != sha(registration):
        missing.append("registered_diagnoses")
    stats = summarize(samples)
    # Scale windows carry the publication timers. Intervention claims require a separate calibration review.
    gates = {k: v for k, v in thresholds(stats).items() if k not in ("diagnosis_p95", "prediction_p90")}
    if stats["all"]["matched"] != stats["all"]["total"]:
        missing.append("unobserved_diagnoses")
    if stats["false_confirmations"]["total"] < 299 and not stats["false_confirmations"]["hits"]:
        gates["false_confirmations"] = "MISSING"
    if stats["false_confirmations"]["hits"]:
        gates["false_confirmations"] = "FAIL"
    if phase == "P2" and stats["top1"]["rate"] is not None and stats["top1"]["rate"] < 0.90:
        gates["top1"] = "FAIL"
    for key, state in gates.items():
        if state != "PASS":
            (failures if state == "FAIL" else missing).append("quality:" + key)
    return dict(gates=gates, metrics=stats)


def review(plan, directory, approval, approval_digest):
    result = dict(
        schema="etrace.production-verdict/v1",
        status="MISSING",
        release_eligible=False,
        signed_off_for_scope=False,
        missing=[],
        failures=[],
        unsupported=[],
    )
    failures, missing = result["failures"], result["missing"]
    if plan["mode"] != "audit" or not approval:
        missing.append("independent_approval")
        return result
    if "production_review" not in plan:
        missing.append("pre_registration")
        return result
    try:
        registry = authority(approval, expected_digest=sha(approval_digest))
        subject = registry["subject"]
        files = subject["files"]
        raw = read(directory / "manifest.json")
        manifest = parse(raw)
        anchor = digest(raw)
        require(anchor == sha(subject["manifest_digest"]) and manifest["status"] == "BOUND", "unbound review")
        a = manifest["allocation"]
        observer = directory / "observer.json"
        seal = authority(observer, expected_digest=sha(files["observer.json"]))
        start = number(manifest["bound_ns"], "start", 1)
        end = number(seal["closed_ns"], "closed", start, min(time.time_ns(), a["expiry_ns"]))
        scope_digest = review_approvals(registry, a, end, result)
        require(
            seal["scope_digest"] == scope_digest
            and seal["source"] == "full_agent"
            and seal.get("synthetic", False) is False,
            "non-hardware or foreign scale evidence",
        )
        registration = plan["production_review"]
        scope = result["scope"]
        require(
            registration["environment"]
            == {key: scope[key] for key in (*ENVIRONMENT_FIELDS, "commit", "environment")},
            "environment drift since registration",
        )
        stages, _, _ = requirements(plan, a)
        phase = plan["phase"]
        require(
            all(phase >= ("P0" if s[1] == "0" else "P1" if s in ("G1", "G2", "F1") else "P2") for s in stages),
            "tier exceeds phase",
        )
        if phase == "P1" and scope["environment"] != "production_pilot":
            missing.append("production_pilot")
        require(isinstance(a["strata"], dict) and a["strata"], "unregistered workload")
        for workload in {s["workload"] for s in a["strata"].values()}:
            covered = {s["capture"] for s in a["strata"].values() if s["workload"] == workload}
            if covered != {"steady", "enhanced"}:
                missing.append("paired_capture:" + token(workload, "workload"))
        result.update(
            stages=stages,
            approval_digest=approval_digest,
            files=files,
            start_ns=start,
            reviewed_ns=max((item["approved_ns"] for item in registry["approvals"]), default=end),
            expires_ns=registry["expires_at_ns"],
        )
        incident = directory / "incident.etrace"
        require(
            file_digest(incident) == subject["package_digest"] and incident.stat().st_size,
            "incident package changed",
        )
        absent = [name for name in FILES if not (directory / name).is_file()]
        if absent:
            missing.extend(absent)
            return finish(result)

        def records(name, limit):
            for row in rows(directory / name, expected_digest=files[name], count=limit, size=64 << 20):
                require(
                    row["scope_digest"] == scope_digest
                    and row["observer"] == a["observer"]
                    and row.get("synthetic", False) is False
                    and row["environment"] == result["scope"]["environment"],
                    "foreign observation",
                )
                yield row

        scale = result["scale"] = evaluate(plan, directory, observer, observer_digest=files["observer.json"])
        require(scale["manifest_digest"] == anchor, "changed scale input")
        failures.extend(scale["failures"])
        missing.extend(scale["missing"])
        fault, generated = collect(
            plan, directory, files["observations.jsonl"], closed_ns=end, manifest_digest=anchor
        )
        result["exercises"] = fault
        require(
            fault["kernel"] == scope["kernel"] and a["version"] in fault["versions"],
            "hardware inventory does not match approved kernel or agent version",
        )
        failures.extend(fault["failures"])
        missing.extend(fault["missing"])
        result["unsupported"].extend(fault["unsupported"])
        missing.extend("exercise:" + key for key in fault["unsupported"])
        if fault["status"] == "PASS" and "failover.jsonl" in scale["files"]:
            require(
                digest(generated) == seal["files"].get("failover.jsonl"), "failover summary not reproducible"
            )
        hours = max(
            24 if phase == "P0" else 168, plan["fleet"]["steady_days"] * 24 if a["scope"] != "job" else 0
        )
        result["soak"] = check_hours(
            records("hours.jsonl", 8760),
            start,
            end,
            hours,
            manifest["counts"]["logical_nodes"],
            failures,
            missing,
        )
        result["components"] = check_components(
            records("components.jsonl", 256),
            directory,
            a["mode"],
            phase,
            registration["component_cases"],
            result,
        )
        result["quality"] = check_quality(
            records("quality.jsonl", 10000), phase, registration["launches_digest"], failures, missing
        )
    except FileNotFoundError as error:
        missing.append(Path(error.filename).name)
    return finish(result)


def finish(result):
    for field in ("missing", "unsupported", "failures"):
        result[field] = sorted(set(result[field]))
    result["status"] = "FAIL" if result["failures"] else "MISSING" if result["missing"] else "PASS"
    result["signed_off_for_scope"] = result["status"] == "PASS"
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("plan", type=Path)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--approval", type=Path)
    parser.add_argument("--approval-sha256")
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    result = review(config(args.plan), args.directory, args.approval, args.approval_sha256)
    save(args.out, result)
    return {
        k: result[k]
        for k in ("status", "signed_off_for_scope", "missing", "unsupported", "failures", "release_eligible")
    }


if __name__ == "__main__":
    raise SystemExit(cli(main))
