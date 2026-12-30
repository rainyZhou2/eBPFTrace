# SPDX-License-Identifier: Apache-2.0
"""Review sealed intervention predictions against a preregistered calibration and holdout."""

import argparse
from collections import Counter
from pathlib import Path
import random
import statistics
import time

from assurance import digest, encoded, number, parse, publish, read, require, sha, token
from score import bootstrap, canonical_digest, holdout_check, percentile, validate_domain


MAX_DURATION_NS = 3600 * 10**9


def validate_scope(record):
    sha(record["diagnosis_id"])
    number(record["revision"], "revision", 1)
    require(isinstance(record["interventions"], list) and 0 < len(record["interventions"]) <= 128
            and all(isinstance(step, dict) and step for step in record["interventions"]), "missing interventions")
    require(record["observed_baseline_ns"] == record["observed_scenario_ns"] == 0, "mixed model versions")
    validation = record["validation"]
    for key in ("tenant", "job_id", "target_source", "model", "rule_version", "experiment_id"):
        token(validation[key], key)
    for key in ("snapshot_digest", "expanded_targets_digest"):
        sha(validation[key])
    number(validation["target_sequence"], "target sequence", 1)
    for key in ("resolution_ns", "clock_error_ns", "noise_ns"):
        number(validation[key], key, int(key == "resolution_ns"), MAX_DURATION_NS)
    domain = validation["domain"]
    validate_domain(domain)
    if "workload_units" not in domain and "resource_units" not in domain:
        return 0, 0
    exposure = []
    for key in ("workload_units", "resource_units"):
        require(key in domain and domain[key].isascii() and domain[key].isdecimal(), "invalid exposure")
        exposure.append(number(int(domain[key]), key, 1, 2**32 - 1))
    return tuple(exposure)


def scope_digest(record):
    validation = {k: value for k, value in record["validation"].items()
                  if k not in {"training", "holdout", "plan_digest", "approved_by", "expires_at_ns", "revoked"}}
    return canonical_digest(dict(record, validation=validation))


def assignment(seed, count):
    order = ["AB" if i % 2 == 0 else "BA" for i in range(count)]
    random.Random(seed).shuffle(order)
    return order


def launch(run):
    proof = run["launch"]
    units = {key: number(run.get(key, 0), key, 0, 2**32 - 1) for key in ("workload_units", "resource_units")}
    require(bool(units["workload_units"]) == bool(units["resource_units"]), "invalid launch exposure")
    return {**{key: token(run[key], key) for key in ("run_id", "job_id", "time_block")},
            **{key: token(proof[key], key) for key in ("machine_id", "incident_family", "parent_incident")},
            "warmup": run["warmup"], **units}


def check_baselines(data, baseline, costs, ppm, noise, blocked):
    references = {}
    for split in ("training", "holdout"):
        pairs = data[split]
        if not pairs:
            return
        controls = sum(row["control_ns"] for row in pairs)
        if abs(baseline * len(pairs) - controls) * 10**6 > ppm * controls:
            blocked.add("baseline_error")
        references[split] = statistics.fmean(row["unmonitored_ns"] for row in pairs)
    actual = references["holdout"]
    if abs(references["training"] - actual) * 10**6 > ppm * actual:
        blocked.add("corrected_baseline_error")
    if abs(costs["training"] - costs["holdout"]) > max(noise, actual * ppm / 10**6):
        blocked.add("monitoring_cost_drift")


def review(plan, plan_digest, record, predictions, now_ns):
    require(plan["schema"] == "etrace.intervention-plan/v1" and record["model_version"] == 2,
            "unsupported calibration or plan")
    target = validate_scope(record)
    validation = record["validation"]
    noise = max(validation["resolution_ns"], 2 * validation["clock_error_ns"], validation["noise_ns"])
    require(validation["plan_digest"] == sha(plan_digest) and plan["scope_digest"] == scope_digest(record),
            "plan or calibration scope drift")
    require(predictions["schema"] == "etrace.blind-predictions/v1" and predictions["plan_digest"] == plan_digest,
            "blind predictions outside plan")
    seed = number(plan["seed"], "seed", 0, 2**31 - 1)
    minimum = number(plan["minimum_release_pairs"], "pair threshold", 5, 128)
    ppm = number(plan["max_relative_error_ppm"], "error threshold", 0, 100000)
    exclusions = plan["allowed_exclusions"]
    require(isinstance(exclusions, list) and len(exclusions) <= 32, "invalid exclusions")
    allowed = {token(reason, "exclusion") for reason in exclusions}
    require(len(allowed) == len(exclusions) and "rollback_failure" not in allowed, "invalid exclusion rule")
    rows = predictions["rows"]
    require(isinstance(rows, list) and len(rows) <= 128, "invalid predictions")
    blind = {}
    for row in rows:
        rid = token(row["run_id"], "prediction run")
        require(rid not in blind, "duplicate prediction")
        value = row["signed_delta_ns"]
        blind[rid] = number(value, "prediction", -(2**63)) if value is not None else None
    blocked = set()
    if validation["revoked"] is not False:
        blocked.add("calibration_revoked")
    if number(validation["expires_at_ns"], "expiry", 1) <= now_ns:
        blocked.add("calibration_expired")
    token(validation["approved_by"], "approver")
    dimensions = ("job_id", "time_block", "machine_id", "incident_family", "parent_incident")
    prior = {key: set() for key in dimensions}
    prior["job_id"].add(validation["job_id"])
    identities = set()
    counts, measured, costs, errors = {}, [], {}, []
    split_data = dict(validation)
    under = over = wrong = missing = indistinguishable = 0
    for index, split in enumerate(("development", "training", "holdout")):
        planned = plan[split]
        require(isinstance(planned, list) and 0 < len(planned) <= 128, "invalid split")
        for row in planned:
            rid = token(row["run_id"], "launch")
            require(rid not in identities, "duplicate launch")
            identities.add(rid)
            for key in dimensions:
                require(token(row[key], key) not in prior[key], "split leakage in " + key)
        for key in dimensions:
            prior[key].update(row[key] for row in planned)
        if split == "development":
            continue
        observed = validation[split]
        require(isinstance(observed, list) and len(observed) == len(planned), "unregistered or missing launches")
        selected, monitoring, jobs, discard = [], [], set(), Counter()
        warmup = auxiliary = 0
        orders = assignment(seed + index, len(planned))
        for expected, pair, order in zip(planned, observed, orders):
            require(launch(pair) == expected and pair["launch"]["pair_order"] == order, "launch or order drift")
            require(type(pair["warmup"]) is bool and isinstance(pair["discard_reason"], str), "invalid exclusions")
            value = blind.pop(pair["run_id"], None) if split == "holdout" else None
            if pair["launch"]["rollback_verified"] is not True:
                blocked.add("rollback_unverified")
            if pair["warmup"]:
                require(not pair["discard_reason"], "warmup with exclusion")
                warmup += 1
                continue
            if pair["discard_reason"]:
                require(pair["discard_reason"] in allowed, "unregistered exclusion")
                discard[pair["discard_reason"]] += 1
                continue
            exposure = (pair.get("workload_units", 0), pair.get("resource_units", 0))
            require(bool(exposure[0]) == bool(target[0]), "exposure outside plan")
            control = number(pair["control_ns"], "control", 1, MAX_DURATION_NS)
            cost = control - number(pair["unmonitored_ns"], "unmonitored", 1, MAX_DURATION_NS)
            delta = control - number(pair["scenario_ns"], "scenario", 0, MAX_DURATION_NS)
            if exposure != target:
                auxiliary += 1
                continue
            require(pair["job_id"] not in jobs, "reused launch job")
            jobs.add(pair["job_id"])
            selected.append(pair)
            monitoring.append(cost)
            if split == "holdout":
                measured.append(delta)
                if value is None:
                    missing += 1
                    continue
                if abs(delta) <= noise:
                    indistinguishable += 1
                    continue
                under += value < delta
                over += value > delta
                wrong += value * delta <= 0
                errors.append(abs(value - delta) / abs(delta))
        counts[split] = dict(registered=len(planned), paired=len(selected), warmup=warmup,
                             auxiliary=auxiliary, discarded=dict(discard))
        if len(selected) < minimum:
            blocked.add("insufficient_release_pairs")
        if {row["launch"]["pair_order"] for row in selected} != {"AB", "BA"}:
            blocked.add("missing_counterbalanced_pairs")
        costs[split] = statistics.fmean(monitoring) if monitoring else None
        split_data[split] = selected
    require(not blind, "unregistered prediction")
    if missing:
        blocked.add("missing_blind_predictions")
    if wrong:
        blocked.add("direction_mismatch")
    p90 = percentile(errors, .90) if errors else None
    if p90 is None or p90 * 1000000 > ppm:
        blocked.add("blind_delta_error")
    baseline = number(predictions["predicted_baseline_ns"], "baseline", 1)
    predicted = number(predictions["signed_delta_ns"], "predicted effect", -(2**63))
    check_baselines(split_data, baseline, costs, ppm, noise, blocked)
    try:
        interval = holdout_check(split_data, baseline, predicted, "", bootstrap_seed=seed)["ci95_ns"]
    except ValueError as error:
        blocked.add(str(error))
        interval = bootstrap(measured, seed)
    if measured and abs(predicted * len(measured) - sum(measured)) * 1000000 > ppm * abs(sum(measured)):
        blocked.add("delta_error")
    return dict(schema="etrace.intervention-review/v1", plan_digest=plan_digest,
                calibration_digest=canonical_digest(record), registered=counts, monitoring_cost_ns=costs,
                measured_delta_ns=statistics.fmean(measured) if measured else None,
                paired_ci95_ns=interval, predicted_delta_ns=predicted,
                blind=dict(total=len(measured), missing=missing, indistinguishable=indistinguishable,
                           underestimated=under, overestimated=over,
                           wrong_direction=wrong, p90_absolute_relative_error=p90),
                blockers=sorted(blocked), status="REJECTED" if blocked else "REVIEWED", release_eligible=False)


def main():
    parser = argparse.ArgumentParser()
    for key in ("plan", "calibration", "predictions", "out"):
        parser.add_argument("--" + key, type=Path, required=True)
    parser.add_argument("--plan-sha256", required=True)
    parser.add_argument("--predictions-sha256", required=True)
    args = parser.parse_args()
    plan_bytes = read(args.plan, 1 << 20)
    blind_bytes = read(args.predictions, 1 << 20)
    require(digest(plan_bytes) == sha(args.plan_sha256), "plan changed")
    require(digest(blind_bytes) == sha(args.predictions_sha256), "blind predictions changed")
    report = review(parse(plan_bytes), args.plan_sha256, parse(read(args.calibration, 65536)),
                    parse(blind_bytes), time.time_ns())
    report["predictions_digest"] = args.predictions_sha256
    publish(args.out, encoded(report))
    return 1 if report["blockers"] else 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (OSError, TypeError, KeyError, ValueError, RecursionError, AttributeError) as exc:
        raise SystemExit(f"invalid review input: {exc}") from exc
