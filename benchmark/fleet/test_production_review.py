# SPDX-License-Identifier: Apache-2.0
from copy import deepcopy
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

from fault_exercise import exercises, measure
from inventory_check import bind
from production_review import (
    BASE_COMPONENTS,
    HOUR,
    check_components,
    check_hours,
    check_quality,
    review,
    review_approvals,
)
from scale_plan import estimate
from assurance import config, digest, encoded, file_digest, parse, publish, save

ROOT = Path(__file__).resolve().parent
A = "a" * 64
B = "b" * 64
SECOND = 10**9
RUN = dict(run_id="run", attempt_id="attempt")
JOB = dict(tenant="tenant", job_id="job", job_attempt="first")
NODE = dict(
    **RUN,
    cluster_uid="cluster",
    node_uid="node",
    boot_id="boot",
    physical_host="host",
    rack="rack",
    kernel="linux",
    cpu_model="cpu",
    storage="ssd",
    agent_version="v1",
    node_generation="n1",
    rack_generation="r1",
    cgroup_millicores=1000,
    btf_digest=A,
    probe_digest=B,
    virtualization="physical",
    jobs=[JOB],
)


def observation(case, start=1):
    return dict(
        **RUN,
        case=case,
        observer="monitor",
        injector="controller",
        status="OBSERVED",
        environment="dedicated_hardware",
        independent_readback=True,
        clock_domain="lab",
        fault_ns=start,
        service_ns=start + 120 * SECOND,
        verified_ns=start + 430 * SECOND,
        visible_ns=start + 150 * SECOND,
        drained_ns=start + 420 * SECOND,
        before_digest=A,
        after_digest=A,
        expected_digest=B,
        observed_digest=B,
        unmarked_loss=0,
        wrong_confirmations=0,
        cross_tenant=0,
        expired_probes=0,
        source_instance="source",
        source_last=110,
        wal_synced=100,
        replica_verified=90,
        recovered_prefix=100,
        reported_gap=10,
        source_prefix_digest=A,
        recovered_prefix_digest=A,
        late_revision_verified=True,
        restarted_queue_empty=True,
        withdrawals=[dict(node_uid="node", issued_ns=start, removed_ns=start + SECOND)],
        active_probes=0,
        plans=0,
        sockets=0,
        locks=0,
        file_descriptors=0,
        maps=0,
        bindings=0,
        old_binary_running=True,
        old_query_readable=True,
        business_restored=True,
        acquired_ns=start + 121 * SECOND,
        published_ns=start + 181 * SECOND,
        stale_writes=2,
        rejected_writes=2,
        valid_roots=1,
        revision_regressions=0,
        new_grants=0,
        slot_lifetime_ns=20 * SECOND,
        unchanged_pulse_ns=21 * SECOND,
        deadline_overruns=0,
        old_only=0,
        new_only=0,
        early_ack=0,
        old_revision_readable=True,
    )


def hours(count, start):
    for i in range(count):
        yield dict(
            hour=i,
            start_ns=start + i * HOUR,
            end_ns=start + (i + 1) * HOUR,
            nodes=1,
            fd=4,
            threads=2,
            p99_ns=20,
            cpu_millicores=100,
            rss_bytes=2048,
            map_bytes=16,
            disk_bytes=100,
            queue_depth=1,
            raw_bytes=256,
            summary_bytes=32,
            index_bytes=8,
            recovery_bytes=4,
            lost_marked=0,
            lost_unmarked=0,
            orphaned_plans=0,
            unbounded_growth=0,
            queue_overruns=0,
            business_violations_2min=0,
            hard_limit_hits=0,
            process_roll=i == 1,
            host_restart=i == 2,
        )


def quality():
    for i in range(301):
        negative, unknown = i < 299, i == 300
        roots = [] if negative or unknown else ["id"]
        hits = [] if negative or unknown else ["rank"]
        truth = dict(
            negative=negative,
            identifiable=not unknown,
            roots=roots,
            labels=[],
            affected_ranks=hits,
            duration_ns=1,
        )
        observed = dict(roots=roots, labels=[], affected_ranks=hits, unknown=unknown)
        yield dict(launch_id=f"launch-{i}", truth=truth, observed=observed, blind=True)


def trial(root, overload=False, synthetic_windows=False):
    plan = config(ROOT / "scale-v1.json")
    environment = dict(
        commit="a" * 40,
        profile="full",
        architecture="arm64",
        kernel="linux",
        device="cpu",
        driver="na",
        cuda="na",
        nccl="na",
        framework="na",
        network="local",
        environment="dedicated_hardware",
    )
    plan["production_review"] = dict(
        environment=environment,
        component_cases={key: digest(encoded(["readback"])) for key in BASE_COMPONENTS},
        launches_digest=digest(encoded(sorted(r["launch_id"] for r in quality()))),
    )
    plan.update(mode="audit", phase="P0", authority="scheduler", observer="monitor", rollback="undo")
    plan["fleet"].update(
        expected_clusters=1,
        expected_nodes_per_cluster=1,
        steady_days=1,
        grant_limits={k: 1 for k in plan["fleet"]["grant_limits"]},
    )
    strata = {s: dict(workload="service", capture=s) for s in ("steady", "enhanced")}
    allocation = dict(
        **RUN,
        authority="scheduler",
        observer="monitor",
        allocation_id="alloc",
        rollback="undo",
        dedicated=True,
        version="v1",
        workload="search",
        binary_digest=A,
        config_digest=B,
        inventory_digest=digest(encoded(NODE)),
        hosts=[NODE],
        plan_digest=estimate(plan)["plan_digest"],
        start_ns=1,
        expiry_ns=time.time_ns() + HOUR,
        mode="local",
        scope="fleet",
        strata=strata,
    )
    save(root / "plan", plan)
    save(root / "allocation", allocation)
    directory = root / "trial"
    start = time.time_ns() - 25 * HOUR
    with patch("inventory_check.time.time_ns", return_value=start):
        anchor = bind(plan, root / "allocation", directory)["manifest_digest"]
    scope = {
        k: allocation[k]
        for k in (
            "run_id",
            "attempt_id",
            "observer",
            "version",
            "mode",
            "scope",
            "binary_digest",
            "config_digest",
            "plan_digest",
            "inventory_digest",
            "workload",
        )
    }
    scope.update(**environment, full_agent=True)
    prefix = dict(scope_digest=digest(encoded(scope)), observer="monitor", environment="dedicated_hardware")

    def stream(name, items, fields=RUN):
        return publish(directory / (name + ".jsonl"), b"".join(encoded({**fields, **r}) for r in items))

    allowed = exercises(plan, allocation)[1]
    observations = publish(
        root / "observations",
        b"".join(encoded(dict(observation(case, start), manifest_digest=anchor)) for case in sorted(allowed)),
    )
    output = subprocess.run(
        [
            sys.executable,
            "-B",
            ROOT / "fault_exercise.py",
            root / "plan",
            directory,
            "--observations",
            root / "observations",
            "--observations-sha256",
            observations,
        ],
        capture_output=True,
        timeout=15,
    )
    if output.returncode:
        raise AssertionError(output.stdout + output.stderr)
    files = {
        "node_inventory.jsonl": allocation["inventory_digest"],
        "failover.jsonl": file_digest(directory / "failover.jsonl"),
    }
    files["coverage.jsonl"] = stream(
        "coverage",
        [
            dict(
                node_uid="node",
                deployed=True,
                alive=True,
                queryable=True,
                independent_health=True,
                effective_minutes=[[0, 1440]],
            )
        ],
    )
    files["installed_limits.jsonl"] = stream(
        "installed_limits",
        [dict(node_uid="node", config_digest=B, cpu_millicores=200, rss_bytes=256 << 20, map_bytes=64 << 20)],
    )
    files["node_costs.jsonl"] = stream(
        "node_costs",
        [
            dict(
                node_uid="node",
                elapsed_ns=24 * HOUR,
                hourly_samples=24,
                agent_cpu_ns=100,
                analysis_cpu_ns=80,
                bpf_cpu_ns=10,
                rss_peak_bytes=2048,
                map_peak_bytes=16,
                sdk_cpu_ns=10,
                disk_bytes=100,
                network_bytes=10,
                fd_peak=4,
                threads_peak=2,
                lost_marked=0,
                lost_unmarked=0,
                unreclaimed=0,
                business_violations_2min=0,
                hard_limit_hits=0,
                unbounded_growth=0,
                cross_tenant=0,
            )
        ],
    )
    files["grants.jsonl"] = stream(
        "grants",
        [
            dict(
                **JOB,
                allocation_epoch="alloc",
                node_uid="node",
                grant_id="grant",
                active_ns=start,
                withdrawn_ns=start + SECOND,
                not_after_ns=start + 2 * SECOND,
                issued_ns=start,
                binding_generation=1,
                authorized=True,
                probe_readback=True,
                baseline_restored=True,
                fence=1,
            )
        ],
    )
    metric = dict(throughput=1, p99_ns=100)
    files["pairs.jsonl"] = stream(
        "pairs",
        (
            dict(
                stratum=s,
                pair_id=s + str(i),
                baseline_id="a" + s + str(i),
                candidate_id="b" + s + str(i),
                baseline_workload=A,
                candidate_workload=A,
                status="COMPLETE",
                samples=40,
                enhanced_seconds=10,
                baseline=metric,
                candidate=dict(throughput=0.98, p99_ns=104) if overload else metric,
            )
            for s in strata
            for i in range(30)
        ),
    )
    files["windows.jsonl"] = stream(
        "windows",
        (
            dict(
                kind="local",
                window_id=str(i),
                launch_id=str(i),
                observer_verified=True,
                synthetic=synthetic_windows,
                clock_domain="lab",
                events=10000,
                targets=1,
                status="COMPLETE",
                trigger_seen=start,
                local_durable=start + 1,
                required_inputs_ready=start + 2,
                first_result=start + 3,
                verified_result=start + 4,
                published=start + 5,
                correct=True,
            )
            for i in range(200)
        ),
    )
    seal = dict(
        **RUN,
        observer="monitor",
        manifest_digest=anchor,
        environment="dedicated_hardware",
        closed_ns=start + 24 * HOUR,
        scope_digest=prefix["scope_digest"],
        source="full_agent",
        files=files,
        wrong_confirmations=0,
        unmarked_loss=0,
        expired_probes=0,
        cross_tenant=0,
        conflicting_roots=0,
        unauthorized_bindings=0,
    )
    components = []
    for key in sorted(BASE_COMPONENTS):
        raw = encoded(dict(**prefix, component=key, measured=True, cases={"readback": "PASS"}))
        ref = publish(directory / ("evidence-" + digest(raw)), raw)
        components.append(dict(component=key, status="MEASURED", registered=1, passed=1, report_digest=ref))
    pins = {
        "observations.jsonl": observations,
        "observer.json": save(directory / "observer.json", seal),
        "hours.jsonl": stream("hours", hours(24, start), prefix),
        "components.jsonl": stream("components", components, prefix),
        "quality.jsonl": stream("quality", quality(), prefix),
    }
    consensus = dict(
        package_digest=publish(directory / "incident.etrace", b"test-archive"),
        path_digest=A,
        unknowns_digest=B,
        next_capture_digest=A,
    )
    subject = dict(scope=scope, manifest_digest=anchor, files=pins, **consensus)
    endorsements = [
        dict(
            role=role,
            reviewer=role,
            approved_ns=time.time_ns(),
            subject_digest=digest(encoded(subject)),
            offline=True,
            decision="APPROVED",
            **consensus,
        )
        for role in ("sre", "framework", "platform")
    ]
    register = dict(
        schema="etrace.production-review/v1",
        subject=subject,
        expires_at_ns=time.time_ns() + HOUR,
        approvals=endorsements,
    )
    pin = save(root / "approval", register)
    return plan, allocation, register, pin


class ProductionReview(unittest.TestCase):
    def test_real_seal_cannot_promote_synthetic_windows(self):
        with tempfile.TemporaryDirectory() as path:
            root = Path(path)
            plan, _, _, pin = trial(root, synthetic_windows=True)
            with self.assertRaisesRegex(ValueError, "synthetic"):
                review(plan, root / "trial", root / "approval", pin)

    def test_unsupported_prediction_survives_gate_normalization(self):
        samples = list(quality())
        registered = digest(encoded(sorted(item["launch_id"] for item in samples)))
        for value in (0, 500, -500):
            samples[-1]["observed"]["prediction"] = value
            failures, missing = [], []
            report = check_quality(samples, "P0", registered, failures, missing)
            self.assertEqual(report["gates"]["safe_degradation"], "FAIL")
            self.assertIn("quality:safe_degradation", failures)
            self.assertFalse(missing)

    def test_component_cannot_hide_synthetic_source_behind_measured_flag(self):
        with tempfile.TemporaryDirectory() as path:
            root = Path(path)
            fields = dict(
                component="agent", scope_digest=A, observer="monitor", environment="dedicated_hardware"
            )
            raw = encoded(dict(**fields, measured=True, synthetic=True, cases={"readback": "PASS"}))
            ref = publish(root / ("evidence-" + digest(raw)), raw)
            row = dict(**fields, registered=1, passed=1, status="MEASURED", report_digest=ref)
            with self.assertRaisesRegex(ValueError, "synthetic"):
                check_components(
                    [row],
                    root,
                    "local",
                    "P0",
                    {"agent": digest(encoded(["readback"]))},
                    dict(failures=[], missing=[], unsupported=[]),
                )

    def test_signed_reviews_cannot_override_throughput_and_tail_gates(self):
        with tempfile.TemporaryDirectory() as path:
            root = Path(path)
            plan, _, _, pin = trial(root, overload=True)
            report = review(plan, root / "trial", root / "approval", pin)
            self.assertEqual(report["status"], "FAIL")
            self.assertFalse(report["signed_off_for_scope"])
            self.assertIn("overhead:steady/throughput", report["failures"])
            self.assertIn("overhead:steady/p99_ns", report["failures"])
            self.assertNotIn("overhead:enhanced/throughput", report["failures"])

    def test_end_to_end_collect_verify_and_resist_pin_or_offline_disagreement(self):
        with tempfile.TemporaryDirectory() as path:
            root = Path(path)
            plan, allocation, registry, pin = trial(root)
            args = [
                sys.executable,
                "-B",
                ROOT / "production_review.py",
                root / "plan",
                root / "trial",
                "--approval",
                root / "approval",
                "--approval-sha256",
                pin,
                "--out",
                root / "result",
            ]
            completed = subprocess.run(args, capture_output=True, timeout=15)
            self.assertEqual(completed.returncode, 0, completed.stdout + completed.stderr)
            report = parse((root / "result").read_bytes())
            self.assertTrue(report["signed_off_for_scope"])
            self.assertFalse(report["release_eligible"])
            self.assertEqual(report["soak"]["measured_hours"], 24)
            self.assertEqual(report["scale"]["business"]["steady"]["pairs"], 30)
            command = [sys.executable, "-B", ROOT / "fault_exercise.py", root / "plan", root / "trial"]
            listed = subprocess.run([*command, "--list-cases"], capture_output=True, check=True, timeout=10)
            self.assertEqual(set(parse(listed.stdout)["cases"]), exercises(plan, allocation)[1])
            missing = subprocess.run(
                [*command, "--observations", root / "absent", "--observations-sha256", B],
                capture_output=True,
                timeout=10,
            )
            self.assertEqual(missing.returncode, 77)
            self.assertEqual(parse(missing.stdout)["status"], "MISSING")
            with self.assertRaisesRegex(ValueError, "authority digest"):
                review(plan, root / "trial", root / "approval", B)
            closed = time.time_ns() - HOUR
            for field, wrong in (("version", "v2"), ("environment", "synthetic"), ("full_agent", False)):
                modified = deepcopy(registry)
                modified["subject"]["scope"][field] = wrong
                with self.assertRaises(ValueError):
                    review_approvals(modified, allocation, closed, dict(failures=[], missing=[]))
            registry["approvals"][0]["path_digest"] = B
            registry["expires_at_ns"] = time.time_ns() - 1
            result = dict(failures=[], missing=[])
            review_approvals(registry, allocation, closed, result)
            self.assertIn("offline_disagreement:sre", result["failures"])
            self.assertIn("approval_expired", result["failures"])
            registry["approvals"][1]["reviewer"] = "sre"
            with self.assertRaisesRegex(ValueError, "repeated"):
                review_approvals(registry, allocation, closed, result)
            (root / "trial" / "hours.jsonl").unlink()
            self.assertEqual(review(plan, root / "trial", root / "approval", pin)["status"], "MISSING")
            publish(root / "trial" / "hours.jsonl", b"")
            with self.assertRaisesRegex(ValueError, "digest changed"):
                review(plan, root / "trial", root / "approval", pin)

    def test_loss_timeouts_fencing_and_rollback_failures(self):
        manifest = dict(allocation=dict(**RUN, observer="monitor", authority="scheduler"), bound_ns=1)

        def check(case, **changes):
            return measure(dict(observation(case), **changes), manifest, HOUR, {"node"})

        cutoff = check("disconnect")
        self.assertEqual(cutoff["status"], "PASS")
        self.assertEqual(cutoff["visibility_ms"], 30000)
        self.assertEqual(cutoff["fault_to_visible_ms"], 150000)
        self.assertEqual(check("disk_loss", recovered_prefix=90, reported_gap=20)["exposed"], 10)
        for case, changes in [
            ("wal_after_sync", dict(recovered_prefix=99, reported_gap=11)),
            ("disk_loss", dict(replica_verified=0)),
            ("sdk_exit", dict(reported_gap=0)),
            ("disconnect", dict(visible_ns=150 * SECOND + 2)),
            ("slow_storage", dict(drained_ns=420 * SECOND + 2)),
            ("before_commit", dict(valid_roots=2)),
            ("after_leaf", dict(rejected_writes=1)),
            ("after_commit", dict(published_ns=181 * SECOND + 2)),
            ("api_outage", dict(new_grants=1)),
            ("routing_rollback", dict(early_ack=1)),
            ("rollback", dict(maps=1)),
            ("rollback", dict(withdrawals=[])),
            ("restart", dict(after_digest=B)),
        ]:
            self.assertEqual(check(case, **changes)["status"], "FAIL", case)
        with self.assertRaises(ValueError):
            check("rollback", injector="monitor")
        with self.assertRaises(ValueError):
            check("wal_after_sync", environment="synthetic")
        with self.assertRaises(ValueError):
            check("wal_after_sync", synthetic=True)
        self.assertEqual(
            check("wal_after_sync", status="UNSUPPORTED", reason="platform")["status"], "UNSUPPORTED"
        )

    def test_hourly_continuity_and_hard_limits(self):
        samples = list(hours(168, 1))
        failures, missing = [], []
        check_hours(samples, 1, 168 * HOUR + 1, 168, 1, failures, missing)
        self.assertFalse(failures or missing)
        with self.assertRaisesRegex(ValueError, "duplicate"):
            check_hours(samples + [samples[-1]], 1, 168 * HOUR + 1, 168, 1, failures, missing)
        samples.pop(35)
        samples[50]["rss_bytes"] = 257 << 20
        samples[90]["lost_unmarked"] = 1
        check_hours(samples, 1, 168 * HOUR + 1, 168, 1, failures, missing)
        self.assertIn("hourly_continuity", missing)
        self.assertIn("hourly_limit:rss_bytes", failures)
        self.assertIn("stop_expansion:lost_unmarked", failures)

    def test_missing_synthetic_unsupported_and_unobserved_controls(self):
        result = dict(failures=[], missing=[], unsupported=[])
        items = [
            dict(component="agent", status="SYNTHETIC", registered=1, passed=1, reason="replay"),
            dict(component="sdk", status="UNSUPPORTED", registered=0, passed=0, reason="arch"),
        ]
        check_components(items, None, "local", "P1", {}, result)
        self.assertIn("component:agent", result["missing"])
        self.assertIn("sdk", result["unsupported"])
        samples = list(quality())
        samples[0]["observed"] = None
        report = check_quality(samples[1:], "P1", A, [], [])
        self.assertEqual(report["gates"]["false_confirmations"], "MISSING")
        failures, missing = [], []
        samples[1]["observed"]["roots"] = ["false-positive"]
        check_quality(samples, "P1", A, failures, missing)
        self.assertIn("quality:false_confirmations", failures)
        self.assertIn("unobserved_diagnoses", missing)
        self.assertIn("registered_diagnoses", missing)
        self.assertEqual(review(config(ROOT / "scale-v1.json"), None, None, None)["status"], "MISSING")


if __name__ == "__main__":
    unittest.main()
