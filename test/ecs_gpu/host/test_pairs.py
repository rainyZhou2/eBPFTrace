import itertools
from pathlib import Path
import unittest

from host_session import PROFILES, configuration
from pairs import interval, schedule, summary
from raw_evidence import closed_wait, observed_in
from review import wait_matches


class PairTest(unittest.TestCase):
    def test_balanced(self):
        blocks = schedule({m: 4 for m in PROFILES}, 0)
        self.assertEqual(len(blocks), 24)
        for mode in PROFILES:
            self.assertEqual(blocks.count([mode, "off"]), 2)
            self.assertEqual(blocks.count(["off", mode]), 2)
        self.assertEqual(set(itertools.chain(*blocks)), set(PROFILES) | {"off"})
        self.assertEqual(blocks, schedule({m: 4 for m in PROFILES}, 0))
        for invalid in [{"unknown": 1}, {"standard": 0.1}, {"deep": -1}, {"adaptive": 99}]:
            with self.assertRaises(ValueError):
                schedule(invalid, 1)

    def test_interval(self):
        self.assertEqual(interval([0.0] * 29, 3)["status"], "INCONCLUSIVE")
        self.assertEqual(interval([0.015] * 30, 3)["status"], "FAIL")
        self.assertEqual(interval([0.005] * 30, 3)["status"], "PASS")
        self.assertEqual(interval([0.005, 0.015] * 15, 3)["status"], "INCONCLUSIVE")

    def test_missing_or_duplicate(self):
        row = dict(pair=0, mode="standard")
        for records in [[row], [row, row], [row, dict(pair=1, mode="off")], [dict(pair=0, mode="off")]]:
            with self.assertRaises(ValueError):
                summary(records, 1)

    def test_wait_identity_and_ambiguity(self):
        phase = dict(name="lock_contention", start_ns=20, wall_start_ns=120, pid=2, lock_waits=[[3, 30, 80]])
        wait = dict(kind="OFF_CPU_BLOCKED", pid=2, tid=3, start_ns=131, end_ns=179, evidence_id="a")

        def candidates(*observed):
            windows = [dict(observations=[dict(original_wait=w)]) for w in observed]
            return wait_matches([phase], dict(windows=windows))[0]

        self.assertEqual(candidates(wait, wait)["observed_ns"], 48)
        self.assertIsNone(candidates(dict(wait, tid=4))["observed_ns"])
        self.assertIsNone(candidates(dict(wait, pid=4))["observed_ns"])
        self.assertIsNone(candidates(dict(wait, start_ns=159))["observed_ns"])
        self.assertIsNone(candidates(wait, dict(wait, start_ns=132))["observed_ns"])
        with self.assertRaises(ValueError):
            candidates(wait, dict(wait, evidence_id="b"))
        with self.assertRaises(ValueError):
            candidates(dict(wait, end_ns=120))

    def test_pid_scoped(self):
        for mode in PROFILES:
            settings = configuration(123, Path("/private/work"), mode)
            policy = settings["causality"]
            self.assertEqual(policy["target_pid"], 123)
            self.assertEqual("incident" in settings, mode == "adaptive")
            self.assertEqual("startup_probes" in policy, mode in ("tiered", "deep"))
            self.assertFalse(settings["baseline"].get("gpu_host_wait"))
            size = 192 if policy["linux_events"] else 96
            self.assertEqual(policy["max_map_bytes"], size << 20)

    def test_explicit_map_budget(self):
        for mode in PROFILES:
            settings = configuration(123, Path("/private/work"), mode, map_mib=64)
            self.assertEqual(settings["causality"]["max_map_bytes"], 64 << 20)
        for invalid in (True, 1.5, 0, -7, 513):
            with self.assertRaises(ValueError):
                configuration(123, Path("/private/work"), "standard", map_mib=invalid)

    def test_offcpu_profile(self):
        settings = configuration(123, Path("/private/work"), "standard", sample_percent=100)
        self.assertEqual(settings["baseline"]["sample_percent"], 100)
        self.assertFalse(settings["causality"]["linux_events"])
        for invalid in (True, 101, -1, 12.5):
            with self.assertRaises(ValueError):
                configuration(123, Path("/private/work"), "standard", sample_percent=invalid)

    def test_raw_wait(self):
        event = bytes.fromhex("0a04080110022003280d3002520161")
        wait = closed_wait(event)
        self.assertEqual(wait, dict(pid=1, tid=2, start_ns=3, end_ns=13, reason=2, evidence_id="a"))
        for malformed in (event + b"\x20\x06", event[:-1], event.replace(b"\x28\x0d", b"\x28\x01")):
            with self.assertRaises(ValueError):
                closed_wait(malformed)
        phase = dict(
            name="runqueue_control",
            wall_start_ns=7,
            wall_end_ns=16,
            pid=1,
            native_tid=2,
            process_delta=dict(main_runqueue_ns=10),
        )
        candidates = [wait, dict(wait, tid=3), dict(wait, reason=1), dict(wait, start_ns=9, end_ns=18)]
        self.assertEqual(observed_in(phase, candidates)["preempted_ns"], 9)
        self.assertEqual(observed_in(phase, candidates)["preemptions"], 2)


if __name__ == "__main__":
    unittest.main()
