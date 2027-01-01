# SPDX-License-Identifier: Apache-2.0
"""Local negative controls for the offline training audit."""

import unittest

from training_report import checkpoints, longest, verify_nccl


class TrainingEvidence(unittest.TestCase):
    def test_no_arbitrary_winner_on_tie(self):
        self.assertIsNone(longest([{"rank": 1, "ns": 8}, {"rank": 0, "ns": 8}], "ns"))
        self.assertEqual(longest([{"rank": 0, "ns": 7}, {"rank": 1, "ns": 8}], "ns"), 1)

    def test_cuda_ordinal_cannot_substitute_for_bus_identity(self):
        files = {
            "ddp8/123.nccl.log": b"node:123:123 [0] NCCL INFO ncclCommInitRank comm 0x1 rank 0 nranks 8 "
            b"cudaDev 0 nvmlDev 0 busId 89000 commId 0xabc - Init COMPLETE\n"
        }
        ident = dict(host="node", pid=123, rank=0, world=8, local=0)
        self.assertEqual(verify_nccl(files, "ddp8", ident, 0x89000), "0xabc")
        with self.assertRaisesRegex(ValueError, "device or rank"):
            verify_nccl(files, "ddp8", ident, 0x88000)
        files["ddp8/123.nccl.log"] *= 2
        with self.assertRaisesRegex(ValueError, "ambiguous"):
            verify_nccl(files, "ddp8", ident, 0x89000)

    def test_overlap_is_clipped_to_next_step_and_residual_is_separate(self):
        steps = {
            46: dict(start=1, end=3, checkpoint=dict(begin=2, end=3, size=1, sha256="0" * 64)),
            53: dict(start=4, end=6),
            54: dict(start=8, end=10),
            55: dict(start=17),
        }
        receipt = dict(step=53, begin=5, end=15, size=1, sha256="0" * 64)
        phases = {(46, 0, "CHECKPOINT_WRITE"): (2, 3), (53, 0, "CHECKPOINT_WRITE"): (5, 15)}
        rows = {46: {}, 53: {}}
        checkpoints(steps, receipt, phases, rows, True)
        self.assertEqual(rows[53]["overlap_next_step_ns"], 2)
        self.assertEqual(rows[53]["async_residual_after_next_step_ns"], 5)
        with self.assertRaisesRegex(ValueError, "late asynchronous"):
            checkpoints(steps, receipt, phases, rows, False)
