# SPDX-License-Identifier: Apache-2.0
from pathlib import Path
import sys
import tempfile
import time
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from assurance import digest, encoded, file_digest, parse, read
from multihost.plan import prepare, validate_lease
from multihost.launch import coordinate
from multihost.evaluate import evaluate


class MultiHost(unittest.TestCase):
    def setUp(self):
        job = dict(expected_world_size=4, hosts=2, physical_gpus_per_host=2, required_groups=["world_all"])
        self.workload = dict(
            stage="H2",
            strategy="DDP",
            mode="host",
            job=job,
            warmup=20,
            steps=200,
            injection="none",
            delay_ms=0,
            target_ranks=[],
            workload_seed=71,
            truth_version="v1",
        )
        ranks = [
            dict(
                node_uid=f"n{i // 2}",
                boot_id=f"b{i // 2}",
                device_uuid=f"GPU-aaaaaaaa-1111-2222-3333-44444444444{i}",
                local_rank=i % 2,
                generation="g",
                nic="eth0",
                numa=0,
                pci_bdf=f"0000:0{i + 1}:00.0",
                exclusive=True,
                mps=False,
                rank=i,
            )
            for i in range(4)
        ]
        self.lease = dict(
            tenant="t",
            job_id="j",
            allocation_id="a",
            authority="scheduler",
            observer="node",
            rollback="v1",
            expires_ns=time.time_ns() + 120000000000,
            version=1,
            isolated=True,
            automatic_expiry=True,
            workload_digest=digest(encoded(self.workload)),
            modes=["host"],
            max_capture_bytes=4096,
            max_clock_error_ns=80,
            ranks=ranks,
            groups=[dict(group_uuid="world", membership_epoch="1", ranks=[0, 1, 2, 3], kind="world_all")],
        )

    def test_scheduler_closes_after_partial_reservation(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            out = root / "attempt"
            adapter = root / "adapter"
            adapter.write_text("""#!/usr/bin/env python3
import sys,json
r=json.load(sys.stdin)
r.update(accepted=not (r["phase"]=="Arm" and r["node_uid"]=="n1"),permitted=True,probes=True,clock_error_ns=1,
         free_bytes=5000,reserved=True,restored=True,before={"a":1},after={"a":1},remaining_processes=0)
print(json.dumps(r))
""")
            adapter.chmod(0o700)
            self.lease["adapter_digest"] = file_digest(adapter)
            prepare(self.lease, self.workload, out, 60)
            result = coordinate(out, self.lease, adapter)
            self.assertEqual(result["status"], "FAIL")
            self.assertEqual(result["errors"][0]["phase"], "Arm")
            self.assertTrue(parse(read(out / "restore.json"))["restored"])
            with self.assertRaises(FileExistsError):
                coordinate(out, self.lease, adapter)

    def test_unauthorized_hook_and_forged_hosts(self):
        with self.assertRaises(ValueError):
            validate_lease(self.lease, dict(self.workload, delay_ms=10), 60, time.time_ns())
        self.lease["ranks"][2]["boot_id"] = "b0"
        with self.assertRaises(ValueError):
            validate_lease(self.lease, self.workload, 60, time.time_ns())

    def test_masked_injection_is_not_an_effect(self):
        key = dict(run_id="run", attempt_id="attempt", trial_id="trial")
        reference = [
            dict(rank=r, effect_ns=10 if r == 0 else 0, noise_ns=20, measured=True, consumed=True)
            for r in range(4)
        ]
        records = dict(
            **key, clock_error_ns=1, recovered=True, reference=reference, claims=[{"rank": 0, "level": "L2"}]
        )
        spec = dict(**key, workload=self.workload)
        result = evaluate(spec, dict(**key, status="COLLECTED"), records, {"restored": True})
        self.assertIn("false_confirmation", result["failures"])
        reference.pop()
        with self.assertRaises(ValueError):
            evaluate(spec, dict(**key, status="COLLECTED"), records, {"restored": True})
