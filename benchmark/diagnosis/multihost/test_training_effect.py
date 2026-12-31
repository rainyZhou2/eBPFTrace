# SPDX-License-Identifier: Apache-2.0
from copy import deepcopy
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from assurance import digest, encoded
from multihost.training_effect import compare, step_maxima


class TrainingEffect(unittest.TestCase):
    def setUp(self):
        self.data = []
        for run, variant, timings in [("A", False, [[101, 90], [96, 104]]),
                                     ("B", True, [[108, 80], [108, 92]]),
                                     ("R", False, [[100, 91], [97, 103]])]:
            workload = dict(strategy="DDP", gradient_as_bucket_view=variant, synchronized_steps=True,
                            steps=2, warmup=1, workload_seed=71, job=dict(expected_world_size=2),
                            injection="none", delay_ms=0, target_ranks=[])
            self.data.append([dict(workload=workload, config_digest=digest(encoded(workload)), rank=r, local_rank=r,
                                   run_id=run, attempt_id="trial-"+run, world_size=2, world_checksum=3,
                                   step_ns=steps, injected=[], device_uuid=f"cpu-{r}", boot_id="boot",
                                   node_uid="node", groups=[dict(group_uuid="world", membership_epoch="1")],
                                   strategy="DDP", backend="gloo", torch_version="2", cuda=None, nccl=None,
                                   final_loss=0.25, clock_domain="host_monotonic", release_eligible=False)
                              for r, steps in enumerate(timings)])

    def test_max_across_ranks_retains_signed_regressions(self):
        self.assertEqual(step_maxima([[7, 2], [3, 6]]), [7, 6])
        out = compare(*self.data)
        self.assertEqual(out["signed_savings_ns"], [-7, 12])
        self.assertEqual(out["rollback_drift_ns"], [-1, -1])
        self.assertFalse(out["release_eligible"])
        self.assertIsNone(out["gpu_benefit_ns"])

    def test_incomplete_unpaired_or_stale_measurements_fail_closed(self):
        for field, value in [("rank", 0), ("step_ns", [10]), ("run_id", "A"), ("attempt_id", "trial-A"),
                             ("device_uuid", "cpu-0"), ("injected", [1]), ("final_loss", .4),
                             ("config_digest", "0"*64), ("world_checksum", 2), ("backend", "nccl")]:
            rows = deepcopy(self.data)
            rows[1][1][field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                compare(*rows)
        with self.assertRaises(ValueError):
            compare(self.data[0], self.data[1][1:], self.data[2])
        with self.assertRaises(ValueError):
            compare(self.data[0], self.data[1], self.data[0])

    def test_mismatched_seed_cannot_be_hidden_by_a_new_digest(self):
        for row in self.data[1]:
            row["workload"]["workload_seed"] = 20
            row["config_digest"] = digest(encoded(row["workload"]))
        with self.assertRaises(ValueError):
            compare(*self.data)
