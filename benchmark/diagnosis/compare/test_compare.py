# SPDX-License-Identifier: Apache-2.0
from itertools import permutations
from pathlib import Path
import random
import sys
import tempfile
import time
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from assurance import encoded, file_digest, parse, read, rows, save
from compare.blind_score import assignment, score
from compare.plan import schedule
from compare.report import assess
from compare.runner import run

BOUNDS = dict(begin_ns=0, end_ns=200, tolerance_ns=10)


def event(key, start):
    return dict(
        event_id=key,
        actor="a",
        group="g",
        device="gpu",
        operation="op",
        window="w",
        relation="wait",
        peer="b",
        generation="v",
        begin_ns=start,
        end_ns=start + 10,
        error_ns=0,
        missing={},
    )


class CompareTests(unittest.TestCase):
    def test_assignment_matches_exhaustive(self):
        rng = random.Random(71)
        for _ in range(100):
            grid = [[rng.randint(0, 10) for j in range(5)] for i in range(3)]
            optimum = min(sum(grid[i][j] for i, j in enumerate(p)) for p in permutations(range(5), 3))
            pairs = assignment(grid)
            self.assertEqual(len(pairs), 3)
            self.assertEqual(sum(grid[i][j] for i, j in pairs), optimum)

    def test_temporal_matching_and_no_duplicate_credit(self):
        answer = score([event("a", 10), event("b", 20)], [event("x", 14), event("y", 2)], BOUNDS)
        self.assertEqual(sorted(answer["matched"]), [("a", "y"), ("b", "x")])
        self.assertEqual(answer["tp"], 2)
        self.assertEqual(answer["f1"], 1)
        self.assertAlmostEqual(answer["interval_iou"], 12 / 28)
        answer = score([event("a", 10)], [event("x", 10), event("y", 10)], BOUNDS)
        self.assertEqual(answer["fp"], 1)
        self.assertEqual(answer["ambiguous"], ["a"])
        answer = score([], [], BOUNDS)
        self.assertTrue(answer["correct_empty"])
        self.assertIsNone(answer["f1"])
        for bad in ([event("x", 10)] * 2, [dict(event("x", 10), truth=True)], [event("x", 199)]):
            with self.assertRaises(ValueError):
                score([], bad, BOUNDS)

    def test_independent_wrapper_and_immutable_attempts(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            program = root / "adapter"
            program.write_text("""#!/usr/bin/env python3
import json,sys
v=json.load(sys.stdin)
v.update(operation=sys.argv[1],version="1",image_digest="a"*64,authorized=True,plugin_conflict=False,
         dependencies={},available_bytes=1024,completed=True,restored=True,before={"x":1},after={"x":1},
         raw_digest="a"*64, raw_bytes=4,events=[],normalized_count=0,origin="tool",conversion_losses=[])
print(json.dumps(v))
""")
            program.chmod(0o700)
            spec = dict(
                schema="etrace.comparison/v1",
                status="PLANNED",
                release_eligible=False,
                instrumentation="separate_launches",
                truth_visibility="scorer_only",
                unit="job_launch",
                variants=["etrace_candidate", "etrace_pinned"],
                faults=["control"],
                paired_runs_per_stratum=1,
                seed=71,
            )
            tool = dict(
                version="1",
                build_source="repo",
                adapter_digest=file_digest(program),
                image_digest="a" * 64,
                support="SUPPORTED",
                config_digest="b" * 64,
                dependencies={},
                features=[],
                recommended={},
                same_budget={},
                max_bytes=100,
                timeout_s=10,
            )
            catalog = dict(schema="etrace.tools/v1", tools={k: tool for k in spec["variants"]})
            directory = root / "run"
            schedule(spec, catalog, directory)
            seal = dict(registration=file_digest(directory / "registration.json"), results={})
            references = []
            for request in rows(directory / "requests.jsonl"):
                self.assertNotIn("fault", request)
                lease = dict(
                    request=request,
                    window=BOUNDS,
                    isolated=True,
                    automatic_expiry=True,
                    expires_ns=time.time_ns() + 50000000000,
                )
                result = run(catalog, lease, program)
                self.assertEqual(result["status"], "SEALED", result)
                expected = request["attempt_id"]
                seal["results"][expected] = save(directory / (expected + ".json"), result)
                references.append(
                    dict(
                        trial_id=request["trial_id"],
                        attempt_id=expected,
                        source="independent_observer",
                        events=[],
                        window=BOUNDS,
                    )
                )
                lease["request"]["truth"] = "control"
                with self.assertRaises(ValueError):
                    run(catalog, lease, program)
            reference = root / "hidden.jsonl"
            reference.write_bytes(b"".join(map(encoded, references)))
            seal["reference"] = file_digest(reference)
            verdict = assess(directory, seal, reference, root / "report")
            self.assertEqual(verdict["measured"]["total"], 2)
            self.assertFalse(verdict["release_eligible"])
            self.assertEqual(parse(read(root / "report/coverage.json"))["etrace_pinned"]["EVALUATED"], 1)
            seal["results"][expected] = "0" * 64
            with self.assertRaises(ValueError):
                assess(directory, seal, reference, root / "changed")
