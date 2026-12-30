# SPDX-License-Identifier: Apache-2.0
from copy import deepcopy
from pathlib import Path
import tempfile
import time
import unittest

from scale_plan import estimate
from scale_report import evaluate, requirements
from scale_vectors import storm, all_vector, baseline
from storm_driver import audit, replay
from inventory_check import bind
from assurance import config, digest, encoded, parse, save
from measurements import coverage, latency, paired_costs
from multihost.membership_check import membership
from multihost.cut_replay import common_cut
from multihost.receipt_diff import audit_receipts

ROOT = Path(__file__).resolve().parent
REFERENCE = config(ROOT / "scale-v1.json")
SHA = "a" * 64
RUN = dict(run_id="run", attempt_id="attempt")
JOB = dict(tenant="t1", job_id="j1", job_attempt="a")


class ScaleTests(unittest.TestCase):
    def test_paired_cost_limits_are_inclusive_and_use_registered_units(self):
        for capture, throughput, tail, count in (
            ("steady", 99, 103, 30),
            ("steady", 99, 103, 57),
            ("enhanced", 95, 105, 41),
        ):
            pairs = [
                dict(
                    stratum="s",
                    pair_id=f"p{i}",
                    baseline_id=f"b{i}",
                    candidate_id=f"c{i}",
                    status="COMPLETE",
                    baseline_workload=SHA,
                    candidate_workload=SHA,
                    samples=100,
                    enhanced_seconds=30,
                    baseline=dict(throughput=100, step_p99_ns=100),
                    candidate=dict(throughput=throughput, step_p99_ns=tail),
                )
                for i in range(count)
            ]
            rules = {"s": dict(workload="training", capture=capture)}
            failed, missing = [], []
            paired_costs(pairs, rules, failed, missing)
            self.assertFalse(failed or missing, (capture, count, failed))
            for row in pairs:
                row["candidate"].update(throughput=throughput - 0.0001, step_p99_ns=tail + 0.0001)
            paired_costs(pairs, rules, failed, missing)
            self.assertEqual(set(failed), {"overhead:s/throughput", "overhead:s/step_p99_ns"})

    def test_reference(self):
        plan = estimate(REFERENCE)
        self.assertEqual(
            (plan["summary_Bps"], plan["peak_payload_Bps"], plan["nodes"]), (20480000, 62423040, 10000)
        )
        self.assertEqual(plan["steady_seconds"], 14 * 86400)
        self.assertEqual(plan["extra_bytes_per_round"], 80 * 524288 * 20)
        self.assertFalse(plan["approved"])
        self.assertFalse(evaluate(REFERENCE, None, None)["release_eligible"])
        self.assertEqual(evaluate(REFERENCE, None, None)["status"], "MISSING")
        tuned = dict(
            REFERENCE,
            receiver=dict(
                control_Bps=524288,
                replay_Bps=1048576,
                overhead_percent=125,
                sustainable_Bps=5242880,
                utilization_percent=60,
                lost_replicas=1,
            ),
        )
        self.assertEqual(estimate(tuned)["sites"][0]["min_replicas_bandwidth_only"], 3)
        stages, cases, windows = requirements(REFERENCE, {"scope": "combined", "mode": "remote"})
        self.assertEqual(stages, ["F4", "G5"])
        self.assertIn("G5-e", cases)
        self.assertEqual(windows, {"remote", "summary", "full", "update"})

    def test_invalid_contract(self):
        for block, key, value in [
            ("fleet", "expected_nodes", 2),
            ("fleet", "site_grants", [5] * 20),
            ("fleet", "grant_ttl_seconds", 31),
            ("fleet", "renewal_seconds", 90),
            ("job", "expected_world_size", 128),
            ("job", "require_device_ownership", False),
            ("safety", "max_leaf_bytes", 1 << 30),
            ("safety", "fail_closed_on_missing_authority", False),
            ("safety", "live_routes", True),
            ("safety", "allow_fault_injection", 0),
        ]:
            plan = deepcopy(REFERENCE)
            plan[block][key] = value
            with self.assertRaises(ValueError):
                estimate(plan)
        short = deepcopy(REFERENCE)
        short["fleet"]["site_grants"] = [4] * 19 + [0]
        self.assertEqual(estimate(short)["deficit_grants"], 4)
        for data in (b'{"k":1,"k":2}', b'{"k":1e1000}', b'{"k":NaN}'):
            with self.assertRaises(ValueError):
                parse(data)

    def test_history(self):
        ref = baseline(ROOT / "window-reference-20261229.jsonl")
        burst = baseline(ROOT / "window-burst-checked-20261229.jsonl")
        self.assertFalse(ref["original"]["target_met"])
        self.assertTrue(ref["original"]["passed_5s_gate"])
        self.assertEqual(ref["slower_than_5s"], [177, 178, 181, 186])
        self.assertEqual(round(ref["timings"]["arrival_to_query_ms"]["p99"], 2), 6079.66)
        self.assertEqual(round(burst["timings"]["arrival_to_query_ms"]["p95"], 2), 2026.31)
        self.assertFalse(burst["slower_than_5s"])

    def test_vectors_and_untrusted_grants(self):
        self.assertEqual(all_vector()["duplicate"], 500)
        for sites, n, t, want in ((20, 500, 2, 80), (1, 25, 2, 2), (1, 19, 1, 1), (1, 128, 1, 2)):
            self.assertEqual(storm(REFERENCE, sites, n, t)["accepted"], want)
        hosts = [dict(cluster_uid="s", node_uid="u", jobs=[JOB])]
        row = dict(node_uid="u", request_id="r", **JOB)
        self.assertEqual(replay(REFERENCE, hosts, [row] * 1000)["accepted"], 1)
        with self.assertRaises(ValueError):
            replay(REFERENCE, hosts, [dict(row, tenant="unapproved")])
        grant = dict(
            row,
            active_ns=10,
            issued_ns=9,
            not_after_ns=100,
            withdrawn_ns=50,
            fence=1,
            grant_id="g",
            allocation_epoch="one",
            binding_generation=2,
            authorized=True,
            probe_readback=True,
            baseline_restored=True,
        )
        self.assertEqual(audit(REFERENCE, hosts, [grant])["observed"], 1)
        for other in [
            dict(grant, grant_id="r", fence=2),
            dict(grant, grant_id="r", active_ns=50, withdrawn_ns=60),
            dict(grant, grant_id="r", withdrawn_ns=101),
            dict(grant, grant_id="r", authorized=False),
        ]:
            with self.assertRaises(ValueError):
                audit(REFERENCE, hosts, [grant, other])

    def test_immutable_inventory(self):
        plan = deepcopy(REFERENCE)
        plan.update(authority="scheduler", observer="monitor", rollback="undo", mode="audit")
        plan["fleet"].update(
            expected_clusters=1,
            expected_nodes_per_cluster=1,
            grant_limits={k: 1 for k in plan["fleet"]["grant_limits"]},
        )
        host = dict(
            **RUN,
            cluster_uid="c",
            node_uid="n",
            boot_id="b",
            physical_host="p",
            rack="r",
            kernel="k",
            cpu_model="cpu",
            storage="disk",
            agent_version="v",
            node_generation="g",
            rack_generation="g",
            cgroup_millicores=1000,
            btf_digest=SHA,
            probe_digest=SHA,
            virtualization="physical",
        )
        allocation = dict(
            **RUN,
            allocation_id="alloc",
            dedicated=True,
            authority="scheduler",
            observer="monitor",
            rollback="undo",
            version="v",
            workload="d",
            binary_digest=SHA,
            config_digest=SHA,
            inventory_digest=digest(encoded(host)),
            hosts=[host],
            plan_digest=estimate(plan)["plan_digest"],
            start_ns=1,
            expiry_ns=time.time_ns() + 1000000000,
            mode="local",
            scope="fleet",
        )
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            save(root / "allocation", allocation)
            bound = bind(plan, root / "allocation", root / "attempt")
            self.assertEqual(bound["counts"]["physical_hosts"], 1)
            with self.assertRaises(FileExistsError):
                bind(plan, root / "allocation", root / "attempt")
            with self.assertRaises(FileExistsError):
                save(root / "attempt/node_inventory.jsonl", host)
            save(root / "expired", dict(allocation, expiry_ns=1))
            with self.assertRaises(ValueError):
                bind(plan, root / "expired", root / "ignored")

    def test_coverage_and_costs(self):
        hosts = [dict(node_uid=f"n{i}", cluster_uid="c", rack="r") for i in range(2)]
        records = [
            dict(
                node_uid=h["node_uid"],
                deployed=True,
                alive=True,
                queryable=True,
                independent_health=True,
                effective_minutes=[[i * 100, (i + 1) * 100]],
            )
            for i, h in enumerate(hosts)
        ]
        failures, missing = [], []
        data = coverage(hosts, records, 200, failures, missing)
        self.assertEqual(data["effective_ratio"], 0.5)
        self.assertFalse(data["simultaneous"])
        self.assertIn("steady_coverage", failures)
        pairs = [
            dict(
                stratum="s",
                pair_id=f"p{i}",
                baseline_id=f"b{i}",
                candidate_id=f"c{i}",
                status="COMPLETE",
                baseline_workload=SHA,
                candidate_workload=SHA,
                samples=100,
                baseline=dict(throughput=100, step_p99_ns=50),
                candidate=dict(throughput=97, step_p99_ns=51),
            )
            for i in range(30)
        ]
        paired_costs(pairs, {"s": dict(workload="training", capture="steady")}, failures, missing)
        self.assertIn("overhead:s/throughput", failures)
        failures.clear()
        rows = [
            dict(
                kind="local",
                window_id=f"w{i}",
                launch_id=f"l{i}",
                observer_verified=True,
                clock_domain="A",
                events=10000,
                targets=1,
                status="TIMEOUT" if i < 3 else "COMPLETE",
                trigger_seen=1,
                local_durable=2,
                required_inputs_ready=3,
                first_result=200,
                verified_result=300,
                published=400,
                correct=True,
            )
            for i in range(200)
        ]
        result = latency(rows, {"local"}, {}, failures, missing)
        self.assertEqual(result["local"]["complete"], 197)
        self.assertIn("latency_samples:local", missing)
        self.assertIn("completion:local", failures)


class MembershipTests(unittest.TestCase):
    def setUp(self):
        self.job = dict(expected_world_size=2, hosts=2, physical_gpus_per_host=1, required_groups=["world_all"])
        self.ranks = [
            dict(
                node_uid=f"n{i}",
                boot_id=f"b{i}",
                device_uuid=f"GPU-aaaaaaaa-1111-2222-3333-44444444444{i}",
                local_rank=0,
                generation="g",
                nic="eth0",
                numa=0,
                pci_bdf="0000:01:00.0",
                exclusive=True,
                mps=False,
                rank=i,
            )
            for i in range(2)
        ]
        group = dict(group_uuid="uuid", membership_epoch="7", kind="world_all", ranks=[0, 1])
        scope = dict(**RUN, tenant="t", job_id="j")
        self.spec = dict(**scope, authority="scheduler", ranks=self.ranks, groups=[group])
        self.observed = []
        for row in self.ranks:
            process = dict(row, host_tgid=1, birth=12)
            self.observed.append(
                dict(
                    **scope,
                    rank=row["rank"],
                    monitor=dict(process, source="node"),
                    workload=dict(
                        process,
                        source="app",
                        source_instance=row["node_uid"],
                        submitted=True,
                        consumed=True,
                        groups=[group],
                    ),
                )
            )

    def test_missing_and_foreign_rank(self):
        self.assertEqual(membership(self.spec, self.job, self.observed)["status"], "PASS")
        self.assertEqual(membership(self.spec, self.job, self.observed[:1])["missing_ranks"], [1])
        with self.assertRaises(ValueError):
            membership(self.spec, self.job, [self.observed[0]] * 2)
        self.observed[1]["workload"]["birth"] = 10
        with self.assertRaises(ValueError):
            membership(self.spec, self.job, self.observed)
        self.ranks[1]["boot_id"] = "b0"
        with self.assertRaises(ValueError):
            membership(self.spec, self.job, [])

    def test_gaps_and_clock_age(self):
        source = dict(source="node", epoch="epoch")
        spec = dict(**RUN, sources=[source], begin_ns=10, end_ns=30, cutoff_ns=100, clock_domain="UTC")
        row = dict(
            **RUN,
            **source,
            sample_age_ns=1,
            synced=True,
            continuous=True,
            watermark_closed=True,
            durable_seq=4,
            last_seq=3,
            received_ns=50,
            clock_domain="UTC",
            start_latest_ns=9,
            end_earliest_ns=31,
            gaps=[],
        )
        self.assertEqual(common_cut(spec, [row])["status"], "PASS")
        cut = common_cut(spec, [dict(row, gaps=[[13, 17], [14, 18]])])
        self.assertEqual(cut["intervals"], [[10, 13], [18, 30]])
        self.assertEqual(cut["status"], "MISSING")
        self.assertFalse(common_cut(spec, [dict(row, sample_age_ns=30000000001)])["intervals"])
        self.assertFalse(common_cut(spec, [])["intervals"])

    def test_leaf_retry_and_stale_owner(self):
        leaf = dict(leaf_id="l", input_digest=SHA, fence=2, predecessors=[])
        spec = dict(
            **RUN,
            leaves=[leaf],
            plan_digest=SHA,
            revision=1,
            root_digest=digest(encoded({"l": SHA})),
            full_semantic_digest=SHA,
            partition_semantic_digest=SHA,
        )
        row = dict(
            **RUN,
            **leaf,
            plan_digest=SHA,
            revision=1,
            input_bytes=1024,
            events=1,
            edges=0,
            output_bytes=50,
            result_digest=SHA,
            gaps=[],
        )
        self.assertEqual(audit_receipts(spec, [row, row], REFERENCE["safety"])["duplicates"], 1)
        for bad in (
            dict(row, fence=1),
            dict(row, revision=2),
            dict(row, result_digest="b" * 64),
            dict(row, events=50001),
        ):
            with self.assertRaises(ValueError):
                audit_receipts(spec, [row, bad], REFERENCE["safety"])
        self.assertEqual(audit_receipts(spec, [], REFERENCE["safety"])["status"], "MISSING")
