# SPDX-License-Identifier: Apache-2.0
import base64
import copy
import json
from pathlib import Path
import tempfile
import unittest

import kernel_audit as audit
from test_analyze import archive, capture, encode, lines


def stamp(ns, domain="unix", error=2):
    return dict(raw_ns=ns, normalized_ns=ns, domain=domain, calibration_epoch=1, uncertainty_ns=error)


def fixture(rank=0, size=2, token_base=1):
    files = capture("vendor", rank, size)
    first = json.loads(files["operations.jsonl"].splitlines()[0])
    host, job = first["host"], first["job"]
    source = f"activity-{job}-{rank}"
    identity = json.loads(files["identity.json"])
    identity.update(source=source, boot="boot", pidns=100, generation=101)
    files["identity.json"] = encode(identity)
    data, records = [], []
    for index, line in enumerate(files["events.jsonl"].splitlines()):
        done = json.loads(line)
        device = done["collective"]["device"]
        start = first["start_ns"] + index * 10000
        duration = 40 if index % 3 == 2 else 51
        end = start + duration
        token = dict(kind="cuda_external", scope=host, generation=1,
                     opaque_id=base64.b64encode(str(token_base + index).encode()).decode())
        done["id"] = dict(source_instance=f"nccl-{rank}", sequence=2 * index + 2)
        done["stamp"] = stamp(end - 5 if index == 2 else end, "unix_proxy")
        ready = copy.deepcopy(done)
        ready["id"]["sequence"] -= 1
        ready["collective"]["phase"] = "DEVICE_READY"
        ready["collective"].pop("outcome")
        ready["resources"] = [token]
        ready["stamp"] = stamp(start, "unix_proxy")
        kernel = dict(
            provider="etrace-cupti", job_id=job, host_id=host, stamp=stamp(start),
            id=dict(source_instance=source, sequence=index+1), resources=[device, token],
            actor=dict(kind="cuda_stream", scope=host, generation=1, opaque_id="MQ=="),
            activity=dict(activity_kind="cuda_nccl_kernel", end=stamp(end), stream_sequence=index+1),
        )
        data.extend([ready, kernel, done])
        records.append(["cuda_nccl_kernel", start, end])
    count = len(records)
    files["receipt"] = encode(dict(receipts=[dict(
        source=source, first_seq=1, last_seq=count, event_count=count, job_id=job, host_id=host, epoch=1,
        device=device, physical_device=device, sampled=False, dropped=0, records=records,
        opened=stamp(first["start_ns"] - 1), watermark=stamp(end + 100), closed=stamp(end + 200),
        classes=["compute", "copy", "communication"],
    )]))
    files["events.jsonl"] = lines(data)
    files["streams.jsonl"] = lines([
        dict(source=name, sent=n, last=n, job=job, host=host, dropped=0, closed=True, provider=provider)
        for name, n, provider in ((source, count, "etrace-cupti"), (f"nccl-{rank}", count*2, "etrace-nccl"))
    ])
    stats = json.loads(files["stats.json"])
    stats.update(events=len(data), control=2)
    files["stats.json"] = encode(stats)
    return files


class KernelAudit(unittest.TestCase):
    def test_complete_twice_with_same_tokens_on_different_hosts(self):
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            for rank in range(2):
                archive(root, "vendor", rank, fixture(rank))
            result = audit.audit_job(root, "vendor2")
            self.assertEqual(result["status"], "KERNEL_TIMINGS_ONLY")
            self.assertEqual(result["bound"], 38)
            self.assertEqual(result["proxy_definitely_early"], 2)
            self.assertEqual(result["delta_ns"]["n"], 6)
            self.assertEqual(result["delta_ns"]["p50"], -11)
            self.assertEqual(result["per_rank"]["0"]["n"], 3)
            self.assertFalse(result["verified_device_impact"])

    def test_same_host_reuse_rejected(self):
        registry = audit.Registry()
        audit.audit_rank(fixture(0, 16), "vendorf16", 0, registry)
        with self.assertRaisesRegex(ValueError, "token"):
            audit.audit_rank(fixture(1, 16), "vendorf16", 1, registry)

    def test_sixteen_rank_schedule_excludes_only_injected_rank(self):
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            ranks = []
            for host in range(2):
                node = {}
                for rank in range(8 * host, 8 * host + 8):
                    files = fixture(rank, 16, 100 * (rank % 8) + 1)
                    owner = json.loads(files["operations.jsonl"].splitlines()[0])
                    ranks.append(dict(owner, ready=True))
                    node.update({f"{rank}/{k}": v for k, v in files.items()})
                archive(root, "vendor", host, node, "f16")
            controller = dict(job="vendorf16", start_ns=ranks[0]["start_ns"], ranks=ranks)
            (root / "vendorf16.json").write_bytes(encode(controller))
            result = audit.audit_job(root, "vendorf16")
            self.assertEqual(result["bound"], 304)
            self.assertEqual(result["delta_ns"]["n"], 90)
            self.assertEqual(result["per_rank"]["15"]["n"], 3)
            self.assertEqual(result["per_rank"]["1"]["n"], 6)
            self.assertTrue(all(t["late_rank"] != t["waiting_rank"] for t in result["trials"]))

    def test_overlapping_clock_bounds_do_not_prove_early_completion(self):
        files = fixture()
        events = [json.loads(row) for row in files["events.jsonl"].splitlines()]
        events[8]["stamp"]["uncertainty_ns"] = 3
        files["events.jsonl"] = lines(events)
        _, rank = audit.audit_rank(files, "vendor2", 0, audit.Registry())
        result = rank["observations"][2]
        self.assertFalse(result["complete_contains_end"])
        self.assertFalse(result["proxy_definitely_early"])
        self.assertEqual(result["proxy_lead_lower_ns"], 0)

    def test_invalid_tokens_and_devices(self):
        for fault in ("missing", "duplicate", "moved", "wrong_device", "wrong_generation",
                      "extra_kernel", "detached", "clock", "wrong_kind", "unknown"):
            files = fixture()
            events = [json.loads(row) for row in files["events.jsonl"].splitlines()]
            ready, kernel, _ = events[:3]
            if fault == "missing":
                kernel["resources"].pop()
            elif fault == "duplicate":
                ready["resources"].append(ready["resources"][0])
            elif fault == "moved":
                kernel["resources"][1]["scope"] = "elsewhere"
            elif fault == "wrong_device":
                kernel["resources"][0]["opaque_id"] = "MQ=="
            elif fault == "wrong_generation":
                kernel["resources"][0]["generation"] += 1
            elif fault == "extra_kernel":
                events.append(copy.deepcopy(kernel))
            elif fault == "detached":
                events[2]["resources"].append(ready["resources"][0])
            elif fault == "clock":
                kernel["activity"]["end"]["calibration_epoch"] += 1
            elif fault == "wrong_kind":
                kernel["activity"]["activity_kind"] = "cuda_kernel"
            else:
                kernel["resources"][1]["partial"] = True
            files["events.jsonl"] = lines(events)
            with self.subTest(fault=fault), self.assertRaises(ValueError):
                audit.audit_rank(files, "vendor2", 0, audit.Registry())

    def test_incomplete_data_never_produces_delta(self):
        for key in ("dropped", "sampled", "records"):
            files = fixture()
            receipt = json.loads(files["receipt"])
            receipt["receipts"][0][key] = {"dropped": 1, "sampled": True, "records": []}[key]
            files["receipt"] = encode(receipt)
            with self.subTest(key=key), self.assertRaises(ValueError):
                audit.audit_rank(files, "vendor2", 0, audit.Registry())
        with tempfile.TemporaryDirectory() as raw:
            result = audit.audit(Path(raw), ["vendor2"])["jobs"]["vendor2"]
            self.assertEqual(result["status"], "UNVERIFIED")
            self.assertNotIn("delta_ns", result)


if __name__ == "__main__":
    unittest.main()
