# SPDX-License-Identifier: Apache-2.0
import json
import tempfile
import unittest
from pathlib import Path

from joint_review import check_bindings, read_window, validate_placement, summarize_restart
from joint_training import plan_arm


def window(rank, plan):
    case = dict(steps=[10] * 100, elapsed=1200, checksum=1)
    cpu = (rank % 8) * 4
    return dict(
        **plan,
        host=str(rank // 8),
        rank=rank,
        pid=321 + rank,
        boot=f"boot-{rank // 8}",
        begin=100,
        end=5100,
        session_ns=5100,
        output="a" * 64,
        libraries=["a" * 64] * 3,
        cpus=[cpu],
        workers=[cpu + 1],
        capture=[cpu + 2, cpu + 3],
        uuid=f"GPU-{rank:032x}",
        ddp=case,
        reduce=dict(case, checksum=136 * 262144),
    )


class JointReviewTests(unittest.TestCase):
    def test_plugin_and_collective_descriptors_bound_to_communicator(self):
        group = "nccl-0000000000000123"
        good = (group, 400, "a" * 64, 1)
        self.assertEqual(check_bindings("0x123", [good] * 16, True), (6400, 16))
        self.assertEqual(check_bindings("0x123", [], False), (0, 0))
        for bad in [
            (group, 400, "b" * 64, 1),
            (group, 401, "a" * 64, 1),
            ("nccl-0000000000001230", 400, "a" * 64, 1),
        ]:
            with self.assertRaises(ValueError):
                check_bindings("0x123", [good] * 15 + [bad], True)
        for c, bindings, traced in [
            ("0x321", [good] * 16, True),
            ("0x123", [good] * 15, True),
            ("0x123", [good], False),
        ]:
            with self.assertRaises(ValueError):
                check_bindings(c, bindings, traced)

    def test_schedule_digest_and_negative_control(self):
        plan = next(x for x in [plan_arm(12, 0, 0, side) for side in (0, 1)] if not x["traced"])
        row = window(0, plan)
        with tempfile.TemporaryDirectory() as folder:
            p = Path(folder)

            def save(value):
                (p / "windows.jsonl").write_text(json.dumps(value) + "\n")

            save(row)
            self.assertEqual(read_window(p, 0, plan, row["libraries"], 100), row)
            for key, value in [
                ("libraries", ["b" * 64] * 3),
                ("rank", True),
                ("session_ns", 10),
                ("begin", 6000),
                ("traced", 0),
                ("ddp", dict(row["ddp"], elapsed=999)),
            ]:
                save(dict(row, **{key: value}))
                with self.subTest(key=key), self.assertRaises(ValueError):
                    read_window(p, 0, plan, row["libraries"], 100)
            save(row)
            (p / "events.jsonl").touch()
            with self.assertRaises(ValueError):
                read_window(p, 0, plan, row["libraries"], 100)

    def test_no_rank_reuse_or_host_collapse(self):
        windows = [window(i, plan_arm(123, 0, 0, 0)) for i in range(16)]
        validate_placement(windows)
        for key in ("cpus", "pid", "uuid"):
            old = windows[1][key]
            windows[1][key] = windows[0][key]
            with self.assertRaises(ValueError):
                validate_placement(windows)
            windows[1][key] = old
        windows[-1]["output"] = "b" * 64
        with self.assertRaises(ValueError):
            validate_placement(windows)
        windows[-1]["output"] = "a" * 64
        for row in windows:
            row["host"] = "same"
        with self.assertRaises(ValueError):
            validate_placement(windows)

    def test_wall_clock_growth_not_merged_into_throughput(self):
        groups = {}
        for pair in range(12):
            for side in range(2):
                plan = plan_arm(73, 0, pair, side)
                arm = [window(i, plan) for i in range(16)]
                if plan["traced"]:
                    arm[1]["session_ns"] *= 2
                groups[pair, plan["traced"]] = arm
        r = summarize_restart(groups, 73, 0, 100)
        self.assertEqual(r["measurements"]["ddp"]["loss"]["mean"], 0)
        self.assertEqual(r["session_growth_percent"]["mean"], 100)
        groups[11, True].pop()
        with self.assertRaises(ValueError):
            summarize_restart(groups, 73, 0, 100)


if __name__ == "__main__":
    unittest.main()
