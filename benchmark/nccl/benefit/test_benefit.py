# SPDX-License-Identifier: Apache-2.0

import importlib.util
from pathlib import Path
import tempfile
import unittest

from contract import SPLITS, launches, load_plan, plan
from assurance import digest, encoded, save
from audit import Placement, evaluate, verify
from observe import observe


def fixture(root, registered, split, training_pin, mutate=None):
    root.mkdir()
    payload = []
    specs = {}
    for seq, spec in enumerate(launches(registered, split, training_pin), 1):
        specs[spec["run_id"]] = spec
        directory = root / spec["run_id"]
        directory.mkdir()
        workload = spec["workload"]
        seed = workload["workload_seed"]
        attempt = digest(encoded(spec))
        begin = seq * 100000
        step = 800 if spec["arm"] == "B" else 1000
        elapsed = step * registered["steps"]
        pids = [seq * 2, seq * 2 + 1]
        ranks, logs = [], []
        for i, pid in enumerate(pids):
            ranks.append(dict(
                rank=i, local_rank=i, pid=pid, world_size=2, run_id=spec["run_id"], attempt_id=attempt,
                node_uid=digest(split.encode()), boot_id=digest((split + "boot").encode()),
                device_uuid=digest(encoded([split, i]))[:32], device=["test", 1, 1, 1], driver="4"*64,
                backend="nccl", torch_version="torch", cuda="cuda", nccl=[2, 1],
                workload=workload, config_digest=digest(encoded(workload)), strategy="DDP", world_checksum=3,
                groups=[dict(group_uuid="world", membership_epoch="1")], clock_domain="host_monotonic",
                injected=[], first_ns=begin+1, last_ns=begin+elapsed+1, step_ns=[step]*registered["steps"],
                final_loss=.5, initial_sha256=digest(encoded([seed])), final_sha256=digest(encoded([seed, 1])),
                release_eligible=False))
            log = (f"test:{pid}:1 [{i}] NCCL INFO ncclCommInitRankConfig comm 0x1 rank {i} nranks 2 "
                   f"cudaDev {i} nvmlDev {i} busId {i+1} commId 0x{attempt[:16]} - Init COMPLETE\n"
                   f"test:{pid}:1 [{i}] NCCL INFO comm 0x1 rank {i} nranks 2 "
                   f"cudaDev {i} busId {i+1} - Destroy COMPLETE\n").encode()
            (directory / f"nccl-{i}.log").write_bytes(log)
            logs.append(digest(log))
        row = dict(run_id=spec["run_id"], attempt_id=attempt, worker_pids=pids, observer_pid=1000,
                   start_ns=begin, end_ns=begin+elapsed+2, ranks=ranks, nccl_logs=logs,
                   settings="7"*64, resolution_ns=1)
        payload.append(row)
    if mutate:
        mutate(payload)
    for row in payload:
        directory = root / row["run_id"]
        launch = dict(**specs[row["run_id"]], attempt_id=row["attempt_id"])
        (directory / "launch.json").write_bytes(encoded(launch))
        for rank in row["ranks"]:
            (directory / f"rank-{rank['rank']}.json").write_bytes(encoded(rank))
    journal = b"".join(map(encoded, payload))
    (root / "observer.jsonl").write_bytes(journal)
    return digest(journal)


class Audit(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.folders = {k: self.root / k for k in SPLITS}
        self.plan = plan("1"*64, "nccl", 2, 2, 32, 10, 5)

    def fixtures(self, mutate=None):
        train = fixture(self.folders["training"], self.plan, "training", None)
        hold = fixture(self.folders["holdout"], self.plan, "holdout", train, mutate)
        return dict(training=train, holdout=hold)

    def test_protocol_hash_scope_and_order(self):
        path = self.root / "plan"
        pin = save(path, self.plan)
        self.assertEqual(load_plan(path, pin), self.plan)
        with self.assertRaisesRegex(ValueError, "digest"):
            load_plan(path, "2"*64)
        self.plan["orders"]["training"].reverse()
        wrong = self.root / "changed"
        with self.assertRaisesRegex(ValueError, "drift"):
            load_plan(wrong, save(wrong, self.plan))
        with self.assertRaisesRegex(ValueError, "training binding"):
            list(launches(self.plan, "holdout", None))

    def test_positive_replicated_is_never_query_evidence(self):
        self.plan = plan("1"*64, "nccl", 2, 30, 32, 10, 5)
        report = verify(self.plan, self.folders, self.fixtures())
        self.assertEqual(report["status"], "REPLICATED")
        self.assertEqual(report["splits"]["holdout"]["ci95_ns"], [200, 200])
        self.assertFalse(report["release_eligible"])
        self.assertIsNone(report["query_validation_ref"])
        self.assertIsNone(report["gpu_benefit_ns"])

    def test_replayed_attempt(self):
        def replay(payload):
            payload[3]["attempt_id"] = payload[0]["attempt_id"]
            for r in payload[3]["ranks"]:
                r["attempt_id"] = payload[0]["attempt_id"]

        with self.assertRaisesRegex(ValueError, "replay"):
            verify(self.plan, self.folders, self.fixtures(replay))

    def test_reject_reordered_pairs(self):
        with self.assertRaisesRegex(ValueError, "wrong run"):
            verify(self.plan, self.folders, self.fixtures(lambda p: p.reverse()))

    def test_output_mismatch(self):
        def mutate(payload):
            payload[2]["ranks"][0]["final_sha256"] = "7"*64

        with self.assertRaisesRegex(ValueError, "divergent"):
            verify(self.plan, self.folders, self.fixtures(mutate))

    def test_missing_rank(self):
        with self.assertRaisesRegex(ValueError, "missing ranks"):
            verify(self.plan, self.folders, self.fixtures(lambda p: p[1]["ranks"].pop()))

    def test_synchronized_ranks_cannot_spend_the_same_slack_twice(self):
        def mutate(payload):
            durations = payload[0]["ranks"][0]["step_ns"]
            durations[1] += 1
            durations[2] -= 1

        with self.assertRaisesRegex(ValueError, "synchronized step"):
            verify(self.plan, self.folders, self.fixtures(mutate))

    def test_single_step_must_fill_its_rank_window(self):
        self.plan = plan("1"*64, "nccl", 2, 2, 1, 10, 5)

        def mutate(payload):
            payload[0]["ranks"][1]["step_ns"][0] -= 1

        with self.assertRaisesRegex(ValueError, "single step"):
            verify(self.plan, self.folders, self.fixtures(mutate))

    def test_observer_scope(self):
        def mutate(payload):
            payload[1]["observer_pid"] = payload[1]["worker_pids"][0]

        with self.assertRaisesRegex(ValueError, "observer"):
            verify(self.plan, self.folders, self.fixtures(mutate))

    def test_digest_and_nccl_log_integrity(self):
        pins = self.fixtures()
        report = verify(self.plan, self.folders, pins)
        self.assertIn("insufficient_pairs", report["blockers"])
        with self.assertRaisesRegex(ValueError, "digest"):
            verify(self.plan, self.folders, dict(pins, holdout="5"*64))
        path = next(self.folders["holdout"].glob("*/nccl-0.log"))
        path.write_bytes(b"")
        with self.assertRaisesRegex(ValueError, "NCCL initialization"):
            verify(self.plan, self.folders, pins)

    def altered_log(self, change):
        def mutate(payload):
            first = payload[0]
            log = self.folders["holdout"] / first["run_id"] / "nccl-1.log"
            altered = change(log.read_bytes())
            self.assertNotEqual(altered, log.read_bytes())
            log.write_bytes(altered)
            first["nccl_logs"][1] = digest(altered)
        with self.assertRaisesRegex(ValueError, "NCCL|placement"):
            verify(self.plan, self.folders, self.fixtures(mutate))

    def test_missing_communicator_destroy(self):
        self.altered_log(lambda data: data.splitlines(keepends=True)[0])

    def test_reversed_communicator_lifecycle(self):
        self.altered_log(lambda data: b"".join(reversed(data.splitlines(keepends=True))))

    def test_replaced_communicator_at_shutdown(self):
        self.altered_log(lambda data: data.replace(b"INFO comm 0x1", b"INFO comm 0x2"))

    def test_rank_pci_collision(self):
        self.altered_log(lambda data: data.replace(b"busId 2", b"busId 1"))

    def test_rank_pci_drift_across_arms(self):
        self.altered_log(lambda data: data.replace(b"busId 2", b"busId 3"))

    def test_foreign_nccl_host(self):
        self.altered_log(lambda data: data.replace(b"test:", b"other:"))

    def test_runtime_abort_invalidates_completed_communicator(self):
        self.altered_log(lambda data: data + data.splitlines(keepends=True)[1].replace(b"Destroy", b"Abort"))

    def test_swapped_launch_artifact(self):
        pins = self.fixtures()
        first, second, *_ = self.folders["training"].glob("*/launch.json")
        first.write_bytes(second.read_bytes())
        with self.assertRaisesRegex(ValueError, "launch artifact"):
            verify(self.plan, self.folders, pins)

    def test_holdout_rank_file_must_match_journal(self):
        pins = self.fixtures()
        rank = next(self.folders["holdout"].glob("*/rank-1.json"))
        rank.write_bytes((rank.parent / "rank-0.json").read_bytes())
        with self.assertRaisesRegex(ValueError, "rank artifact"):
            verify(self.plan, self.folders, pins)
        rank.unlink()
        with self.assertRaises(FileNotFoundError):
            verify(self.plan, self.folders, pins)

    def test_negative_noise_drift_and_shared_placement(self):
        def metrics(delta):
            pairs = [dict(order=order, baseline_ns=1000, rollback_ns=1200,
                          signed_delta_ns=delta, rank_delta_ns=2, rank_rollback_drift_ns=1)
                     for order in ("AB", "BA")]
            return pairs, Placement("same", "same", ("a", "b"), "r", "v", 1), 1

        report = evaluate(self.plan, dict(training=metrics(5), holdout=metrics(-15)))
        self.assertEqual(report["splits"]["holdout"]["signed_delta_ns"], -15)
        for reason in ("shared_placement", "signed_delta_ns_drift", "training_no_clear_gain",
                       "holdout_AB_order_effect", "holdout_rank_evidence_inconclusive", "holdout_rollback_drift"):
            self.assertIn(reason, report["blockers"])

    @unittest.skipUnless(importlib.util.find_spec("torch"), "requires CPU PyTorch")
    def test_gloo_real_ddp_is_never_gpu_evidence(self):
        import torch.distributed as dist

        if not dist.is_available() or not dist.is_gloo_available():
            self.skipTest("requires Gloo")
        registered = plan("3"*64, "gloo", 2, 1, 8, 2, 1)
        pins = {}
        for split in SPLITS:
            result = observe(self.folders[split], registered, split, pins.get("training"))
            pins[split] = result["observer_sha256"]
        report = verify(registered, self.folders, pins)
        self.assertEqual(report["status"], "FAIL")
        self.assertTrue({"cpu_only", "insufficient_pairs", "shared_placement"} <= set(report["blockers"]))
