# SPDX-License-Identifier: Apache-2.0
"""Immutable sidecar evaluation bundle writer and cross-artifact consistency verifier."""

from pathlib import Path

from assurance import (
    encoded,
    file_digest,
    number,
    parse,
    publish,
    read,
    require,
    rows,
    save,
    scalar,
    sha,
    token,
)
from quality_gate import (
    Trial,
    evaluate_negative_gate,
    evaluate_noninferiority,
    evaluate_r1_latency,
    evaluate_steady_overhead,
)

SPAN_STAGES = {"fetch", "build", "solve", "publish", "coalesce", "replay"}
COVERAGE_VERDICTS = {"COVERED", "PARTIAL", "INVALID"}


def synthesize_verdict_status(gate_statuses, *, has_unsupported_scope=False):
    statuses = set(gate_statuses.values())
    if "INVALID" in statuses:
        return "INVALID"
    if statuses & {"FAIL", "NOT_PROVEN"}:
        return "FAIL"
    if "MISSING" in statuses:
        return "MISSING"
    if "INSUFFICIENT" in statuses:
        return "INSUFFICIENT"
    if "UNSUPPORTED" in statuses or has_unsupported_scope:
        return "UNSUPPORTED"
    return "PASS_SCOPE"


def _validate_trace_spans(trace_spans):
    require(isinstance(trace_spans, list) and len(trace_spans) <= 200000, "invalid trace_spans list")
    seen_windows = set()
    payload = bytearray()
    for row in trace_spans:
        require(isinstance(row, dict), "trace span must be a mapping")
        wid = token(row["window_id"], "window_id")
        token(row["attempt_id"], "attempt_id")
        seen_windows.add(wid)
        stages = row.get("stage_totals_ns")
        require(isinstance(stages, dict) and stages and set(stages) <= SPAN_STAGES, "invalid stage_totals_ns")
        for st_name, val in stages.items():
            number(val, f"stage {st_name}")
        number(row["critical_path_ns"], "critical_path_ns")
        number(row["unaccounted_ns"], "unaccounted_ns")
        payload.extend(encoded(row))
    return bytes(payload), seen_windows


def _validate_claim_scope(claim_scope):
    require(isinstance(claim_scope, dict), "claim_scope must be a mapping")
    require(claim_scope.get("release_eligible") is False, "release_eligible must remain false without hardware seal")
    scope = claim_scope.get("scope")
    require(isinstance(scope, dict), "missing scope mapping")
    for field in ("arch", "kernel_family", "gpu_model", "workload_class", "scale_tier"):
        token(scope.get(field), field)
    evaluated = [token(c, "evaluated_claim") for c in claim_scope.get("evaluated_claims", [])]
    unsupported = [token(c, "unsupported_claim") for c in claim_scope.get("unsupported_claims", [])]
    require(bool(evaluated) and not (set(evaluated) & set(unsupported)), "invalid claim_scope partition")
    return dict(
        schema="etrace.claim-scope/v1",
        scope=dict(scope),
        evaluated_claims=evaluated,
        unsupported_claims=unsupported,
        release_eligible=False,
    )


def _validate_coverage_audit(coverage_audit, valid_windows):
    require(isinstance(coverage_audit, list) and len(coverage_audit) <= 200000, "invalid coverage_audit list")
    payload = bytearray()
    verdicts = []
    for row in coverage_audit:
        require(isinstance(row, dict), "coverage row must be a mapping")
        wid = token(row["window_id"], "window_id")
        require(not valid_windows or wid in valid_windows, "coverage row references unknown window_id")
        token(row["claim"], "claim")
        verdict = row.get("verdict")
        require(verdict in COVERAGE_VERDICTS, "invalid coverage verdict")
        verdicts.append(verdict)
        for key in ("missing_roles", "degraded_roles"):
            require(isinstance(row.get(key), list), f"invalid {key}")
            for role in row[key]:
                token(role, key)
        payload.extend(encoded(row))
    if "INVALID" in verdicts:
        gate = "INVALID"
    elif not verdicts:
        gate = "MISSING"
    elif "PARTIAL" in verdicts:
        gate = "FAIL"
    else:
        gate = "COVERED"
    return bytes(payload), gate


def _validate_quality_pairs(quality_pairs):
    require(isinstance(quality_pairs, list) and len(quality_pairs) <= 100000, "invalid quality_pairs list")
    payload = bytearray()
    trials = []
    overhead_pairs = []
    planned = []
    for row in quality_pairs:
        require(isinstance(row, dict), "quality pair must be a mapping")
        lid = token(row["launch_id"], "launch_id")
        planned.append(lid)
        truth = frozenset(token(e, "truth_edge") for e in row["truth_edges"])
        base_e = frozenset(token(e, "baseline_edge") for e in row["baseline_edges"])
        cand_e = frozenset(token(e, "candidate_edge") for e in row["candidate_edges"])
        require(
            type(row.get("baseline_closed")) is bool and type(row.get("candidate_closed")) is bool,
            "closure flags must be boolean",
        )
        base_tp = scalar(row["baseline_throughput"], "baseline_throughput", minimum=1e-9)
        cand_tp = scalar(row["candidate_throughput"], "candidate_throughput", minimum=1e-9)
        trials.append(
            Trial(
                launch=lid,
                truth=truth,
                old=base_e,
                new=cand_e,
                old_closed=row["baseline_closed"],
                new_closed=row["candidate_closed"],
            )
        )
        overhead_pairs.append((float(base_tp), float(cand_tp)))
        payload.extend(encoded(row))
    return bytes(payload), planned, trials, overhead_pairs


def write_sidecar_bundle(
    out_dir,
    *,
    trace_spans,
    claim_scope,
    coverage_audit,
    quality_pairs,
    negative_errors,
    negative_total,
    r1_scheduled,
    r1_records,
    r1_min_windows=1000,
):
    out = Path(out_dir)
    require(out.is_dir(), "output directory must exist")

    spans_bytes, valid_windows = _validate_trace_spans(trace_spans)
    scope_doc = _validate_claim_scope(claim_scope)
    cov_bytes, cov_gate = _validate_coverage_audit(coverage_audit, valid_windows)
    pairs_bytes, planned, trials, overhead_pairs = _validate_quality_pairs(quality_pairs)

    qual_status, qual_u95 = evaluate_noninferiority(planned, trials) if planned else ("MISSING", None)
    neg_status = evaluate_negative_gate(negative_errors, negative_total)
    ovh_status, ovh_u95 = evaluate_steady_overhead(overhead_pairs)
    r1_status, r1_detail = evaluate_r1_latency(r1_scheduled, r1_records, min_windows=r1_min_windows)

    gates = dict(
        coverage_gate=cov_gate,
        quality_gate=qual_status,
        negative_gate=neg_status,
        overhead_gate=ovh_status,
        r1_latency_gate=r1_status,
    )
    overall = synthesize_verdict_status(gates)

    digests = {
        "trace-spans.jsonl": publish(out / "trace-spans.jsonl", spans_bytes),
        "claim-scope.json": save(out / "claim-scope.json", scope_doc),
        "coverage-audit.jsonl": publish(out / "coverage-audit.jsonl", cov_bytes),
        "quality-pairs.jsonl": publish(out / "quality-pairs.jsonl", pairs_bytes),
    }

    verdict = dict(
        schema="etrace.performance-verdict/v1",
        status=overall,
        release_eligible=False,
        gates=gates,
        metrics=dict(
            quality_degradation_u95=qual_u95,
            steady_throughput_loss_u95=ovh_u95,
            negative_errors=number(negative_errors, "negative_errors"),
            negative_total=number(negative_total, "negative_total"),
            r1_latency=r1_detail,
        ),
        artifacts=digests,
    )
    save(out / "performance-verdict.json", verdict)
    return verdict


def verify_sidecar_bundle(bundle_dir):
    out = Path(bundle_dir)
    verdict = parse(read(out / "performance-verdict.json"))
    require(verdict.get("schema") == "etrace.performance-verdict/v1", "invalid verdict schema")
    require(verdict.get("release_eligible") is False, "release_eligible must be false")

    artifacts = verdict.get("artifacts")
    require(isinstance(artifacts, dict), "missing artifact digests")
    expected_files = {
        "trace-spans.jsonl",
        "claim-scope.json",
        "coverage-audit.jsonl",
        "quality-pairs.jsonl",
    }
    require(set(artifacts) == expected_files, "incomplete sidecar artifact map")
    for fname, expected_sha in artifacts.items():
        actual = file_digest(out / fname)
        require(actual == sha(expected_sha), f"digest mismatch for {fname}")

    scope_doc = parse(read(out / "claim-scope.json"))
    require(
        scope_doc.get("schema") == "etrace.claim-scope/v1" and scope_doc.get("release_eligible") is False,
        "invalid claim-scope.json",
    )

    span_rows = list(rows(out / "trace-spans.jsonl", expected_digest=artifacts["trace-spans.jsonl"]))
    _, valid_windows = _validate_trace_spans(span_rows)
    cov_rows = list(rows(out / "coverage-audit.jsonl", expected_digest=artifacts["coverage-audit.jsonl"]))
    _validate_coverage_audit(cov_rows, valid_windows)
    pair_rows = list(rows(out / "quality-pairs.jsonl", expected_digest=artifacts["quality-pairs.jsonl"]))
    _validate_quality_pairs(pair_rows)

    gates = verdict.get("gates")
    require(isinstance(gates, dict), "missing gate statuses")
    recomputed = synthesize_verdict_status(gates)
    require(recomputed == verdict.get("status"), "verdict status inconsistent with gates")
    return verdict
