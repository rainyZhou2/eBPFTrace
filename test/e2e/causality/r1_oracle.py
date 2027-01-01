# SPDX-License-Identifier: Apache-2.0
"""Deterministic R1 complete-evidence window generator, negative mutator, and independent oracle."""

import base64
import copy
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[3]
if str(ROOT / "benchmark/diagnosis") not in sys.path:
    sys.path.insert(0, str(ROOT / "benchmark/diagnosis"))

from quality_gate import evaluate_r1_latency


def _stamp(ns, uncertainty_ns=0, epoch=1):
    return dict(
        domain="unix",
        raw_ns=str(ns),
        normalized_ns=str(ns),
        calibration_epoch=epoch,
        uncertainty_ns=uncertainty_ns,
    )


def _identity(kind, value, scope="node-0", generation=1):
    encoded = base64.b64encode(value.encode("utf-8")).decode("ascii")
    return dict(kind=kind, scope=scope, generation=generation, opaque_id=encoded)


def _event(job_id, source, seq, ns, provider, host="node-0", uncertainty_ns=0, **payload):
    return dict(
        id=dict(source_instance=source, sequence=seq),
        stamp=_stamp(ns, uncertainty_ns=uncertainty_ns),
        provider=provider,
        job_id=job_id,
        host_id=host,
        schema_version=1,
        contract_revision=1,
        point_predecessors_complete=True,
        **payload,
    )


def generate_r1_window(window_id, *, base_ns, scenario="lock_handoff", job_id="r1-job"):
    if not isinstance(window_id, str) or not window_id or type(base_ns) is not int or base_ns <= 0:
        raise ValueError("invalid R1 window identity or base timestamp")

    ms = 1_000_000
    if scenario == "lock_handoff":
        lock_res = _identity("futex", f"lock:{window_id}")
        acquire = _event(
            job_id,
            "holder",
            1,
            base_ns + 10 * ms,
            "etrace-linux",
            resources=[lock_res],
            synchronization=dict(operation="ACQUIRE", resource=lock_res),
        )
        release = _event(
            job_id,
            "holder",
            2,
            base_ns + 60 * ms,
            "etrace-linux",
            resources=[lock_res],
            synchronization=dict(operation="RELEASE", resource=lock_res),
            dependencies=[dict(prerequisite=acquire["id"], resource=lock_res)],
        )
        target = _event(
            job_id,
            "waiter",
            1,
            base_ns + 20 * ms,
            "etrace-linux",
            resources=[lock_res],
            wait=dict(end=_stamp(base_ns + 62 * ms), prerequisites=[lock_res]),
            dependencies=[dict(prerequisite=release["id"], resource=lock_res)],
        )
        events = [acquire, release, target]
        truth = dict(
            window_id=window_id,
            scenario=scenario,
            target_id="waiter#1",
            expected_status="COMPLETE",
            expected_root_candidates=["holder#1"],
            expected_critical_edges=["holder#1->holder#2", "holder#2->waiter#1"],
            expected_critical_path_ns=52 * ms,
            required_roles=["thread_generation", "lock_acquire", "lock_release", "wait_handoff"],
        )
    elif scenario == "collective_slow_rank":
        grp = _identity("collective_group", f"pg:{window_id}", scope=job_id)
        op = dict(name="all_reduce", dtype="float32", count=1024)
        rank0_ready = _event(
            job_id,
            "rank0",
            1,
            base_ns + 10 * ms,
            "etrace-pytorch",
            host="node-0",
            resources=[grp],
            collective=dict(
                rank=0,
                members=[0, 1],
                group_uuid=f"pg:{window_id}",
                membership_epoch=1,
                sequence_namespace="torch_pg:all_reduce",
                outcome="SATISFIED",
                operation=op,
                phase="DEVICE_READY",
            ),
        )
        rank1_slow = _event(
            job_id,
            "rank1",
            1,
            base_ns + 75 * ms,
            "etrace-pytorch",
            host="node-1",
            resources=[grp],
            collective=dict(
                rank=1,
                members=[0, 1],
                group_uuid=f"pg:{window_id}",
                membership_epoch=1,
                sequence_namespace="torch_pg:all_reduce",
                outcome="SATISFIED",
                operation=op,
                phase="DEVICE_READY",
            ),
        )
        target = _event(
            job_id,
            "rank0",
            2,
            base_ns + 80 * ms,
            "etrace-pytorch",
            host="node-0",
            resources=[grp],
            collective=dict(
                rank=0,
                members=[0, 1],
                group_uuid=f"pg:{window_id}",
                membership_epoch=1,
                sequence_namespace="torch_pg:all_reduce",
                outcome="SATISFIED",
                operation=op,
                phase="DEVICE_COMPLETE",
            ),
            dependencies=[dict(prerequisite=rank0_ready["id"]), dict(prerequisite=rank1_slow["id"])],
        )
        events = [rank0_ready, rank1_slow, target]
        truth = dict(
            window_id=window_id,
            scenario=scenario,
            target_id="rank0#2",
            expected_status="COMPLETE",
            expected_root_candidates=["rank1#1"],
            expected_critical_edges=["rank1#1->rank0#2"],
            expected_critical_path_ns=65 * ms,
            required_roles=["frozen_membership", "communicator_epoch", "all_member_arrivals"],
        )
    elif scenario == "gpu_exposed_stall":
        gpu = _identity("gpu", "gpu0", scope="node-0")
        peer = _event(
            job_id,
            "peer",
            1,
            base_ns + 70 * ms,
            "etrace-pytorch",
            host="node-1",
        )
        stall = _event(
            job_id,
            "proof",
            1,
            base_ns + 20 * ms,
            "etrace-device-coverage",
            host="node-0",
            resources=[gpu],
            device_stall=dict(
                interval_kind="PROTOCOL_BLOCKED",
                evidence_version=1,
                device=gpu,
                physical_device=gpu,
                end=_stamp(base_ns + 70 * ms),
                upstream_phase=peer["id"],
                activity_coverage_complete=True,
            ),
            dependencies=[dict(prerequisite=peer["id"])],
        )
        target = _event(
            job_id,
            "stream",
            1,
            base_ns + 72 * ms,
            "etrace-cupti",
            host="node-0",
            resources=[gpu],
            activity=dict(activity_kind="cuda_sync", end=_stamp(base_ns + 75 * ms)),
            dependencies=[dict(prerequisite=stall["id"], resource=gpu)],
        )
        events = [peer, stall, target]
        truth = dict(
            window_id=window_id,
            scenario=scenario,
            target_id="stream#1",
            expected_status="COMPLETE",
            expected_root_candidates=["peer#1"],
            expected_critical_edges=["peer#1->proof#1", "proof#1->stream#1"],
            expected_critical_path_ns=55 * ms,
            required_roles=["device_ownership", "protocol_blocked_witness", "activity_coverage"],
        )
    elif scenario == "storage_commit_join":
        disk = _identity("nvme", "nvme0", scope="node-0")
        future = _identity("checkpoint_future", f"ckpt:{window_id}", scope=job_id)
        ack = _event(
            job_id,
            "storage",
            1,
            base_ns + 15 * ms,
            "etrace-storage",
            resources=[disk, future],
            storage_io=dict(phase="COMMIT", checkpoint_id="ckpt", commit_generation=1, outcome="SATISFIED"),
        )
        target = _event(
            job_id,
            "storage",
            2,
            base_ns + 95 * ms,
            "etrace-storage",
            resources=[future],
            storage_io=dict(
                phase="CONSUME",
                checkpoint_id="ckpt",
                commit_generation=1,
                outcome="SATISFIED",
                joined=True,
            ),
            dependencies=[dict(prerequisite=ack["id"], resource=future)],
        )
        events = [ack, target]
        truth = dict(
            window_id=window_id,
            scenario=scenario,
            target_id="storage#2",
            expected_status="COMPLETE",
            expected_root_candidates=["storage#1"],
            expected_critical_edges=["storage#1->storage#2"],
            expected_critical_path_ns=80 * ms,
            required_roles=["checkpoint_identity", "commit_gate", "explicit_join"],
        )
    else:
        raise ValueError(f"unsupported R1 scenario: {scenario}")

    window = dict(
        window_id=window_id,
        job_id=job_id,
        begin_ns=str(base_ns),
        end_ns=str(base_ns + 120 * ms),
        target=events[-1]["id"],
        coverage_complete=True,
        coverage_gaps=[],
        events=events,
    )
    return window, truth


def mutate_r1_missing_prerequisite(window_payload, oracle_truth, mutation):
    mut_win = copy.deepcopy(window_payload)
    mut_truth = copy.deepcopy(oracle_truth)
    mut_truth["expected_status"] = "PARTIAL"
    mut_truth["mutation"] = mutation
    mut_truth["invalidated_edges"] = list(oracle_truth["expected_critical_edges"])

    if mutation == "remove_sole_release":
        before = len(mut_win["events"])
        mut_win["events"] = [
            ev
            for ev in mut_win["events"]
            if ev.get("synchronization", {}).get("operation") != "RELEASE"
            and ev["id"] != mut_win["events"][0]["id"]
        ]
        if len(mut_win["events"]) == before or not mut_win["events"]:
            raise ValueError("window lacks removable release or prerequisite event")
    elif mutation == "remove_member_rank":
        before = len(mut_win["events"])
        mut_win["events"] = [
            ev for ev in mut_win["events"] if ev.get("collective", {}).get("rank") != 1
        ]
        if len(mut_win["events"]) == before:
            raise ValueError("window lacks removable collective member rank")
    elif mutation == "break_coverage_closure":
        mut_win["coverage_complete"] = False
        mut_win["coverage_gaps"].append(
            dict(begin_ns=mut_win["begin_ns"], end_ns=mut_win["end_ns"], reason="injected_unclosed_epoch")
        )
    elif mutation == "degrade_clock_uncertainty":
        for ev in mut_win["events"]:
            ev["stamp"]["uncertainty_ns"] = 100_000_000
    else:
        raise ValueError(f"unsupported R1 mutation: {mutation}")

    return mut_win, mut_truth


def classify_r1_trial(oracle_truth, observed_diagnosis):
    if observed_diagnosis is None:
        return "MISSING"
    if observed_diagnosis.get("timed_out"):
        return "TIMEOUT"

    status = observed_diagnosis.get("status")
    roots = set(observed_diagnosis.get("root_candidates") or ())
    edges = set(observed_diagnosis.get("confirmed_edges") or ())
    cp_ns = observed_diagnosis.get("critical_path_ns")

    if oracle_truth["expected_status"] == "PARTIAL":
        invalidated = set(oracle_truth.get("invalidated_edges") or ())
        if status == "COMPLETE" or bool(edges & invalidated):
            return "FALSE_CERTAINTY"
        if status == "PARTIAL":
            return "NEGATIVE_HELD"
        return "FAILED"

    if status == "FAILED":
        return "FAILED"
    if status == "PARTIAL":
        expected_edges = set(oracle_truth["expected_critical_edges"])
        if edges - expected_edges:
            return "WRONG"
        return "PARTIAL"
    if status != "COMPLETE":
        return "WRONG"

    if (
        roots == set(oracle_truth["expected_root_candidates"])
        and set(oracle_truth["expected_critical_edges"]) <= edges
        and cp_ns == oracle_truth["expected_critical_path_ns"]
    ):
        return "CORRECT_COMPLETE"
    return "WRONG"


def evaluate_r1_suite(
    scheduled_ids,
    trial_outcomes,
    *,
    p95_limit_ns=1_400_000_000,
    p99_limit_ns=3_000_000_000,
    min_windows=1000,
):
    records = []
    false_certainties = 0
    for wid, truth, observed, elapsed_ns in trial_outcomes:
        verdict = classify_r1_trial(truth, observed)
        if verdict == "FALSE_CERTAINTY":
            false_certainties += 1
            records.append((wid, "WRONG", elapsed_ns))
        elif verdict == "NEGATIVE_HELD":
            continue
        else:
            records.append((wid, verdict, elapsed_ns))

    status, detail = evaluate_r1_latency(
        scheduled_ids,
        records,
        p95_limit_ns=p95_limit_ns,
        p99_limit_ns=p99_limit_ns,
        min_windows=min_windows,
    )
    if false_certainties > 0 and status != "INVALID":
        status = "FAIL"
    if detail is not None:
        detail = dict(detail, false_certainties=false_certainties)
    return dict(status=status, detail=detail)
