# SPDX-License-Identifier: Apache-2.0
"""Negative controls for inference archive replay."""

import hashlib
import io
from pathlib import Path
import tarfile
import tempfile
import unittest

from inference_events import capture_inference, check_streams, read_stream
from inputs import encode


class InferenceEvents(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.events = [
            dict(
                host_id="host",
                job_id="trial",
                provider="etrace-workload",
                stamp={"normalized_ns": str(timestamp)},
                id=dict(source_instance="workload", sequence=i + 1),
                workload_phase=dict(
                    run_key="trial",
                    workload_kind="vllm",
                    unit_key="r",
                    phase="OUTPUT",
                    result="SATISFIED",
                    token_index=str(i),
                    output_tokens=1,
                ),
            )
            for i, timestamp in enumerate((100, 200, 300))
        ]
        self.receipt = dict(
            job="trial",
            host="host",
            source="workload",
            provider="etrace-workload",
            closed=True,
            dropped=0,
            sent=3,
            last=3,
        )
        self.request = dict(output_ns=[100, 200, 300], output_tokens=3)
        self.result = dict(
            status="PASS",
            mode="etrace",
            delivery=dict(queue_drops=0),
            tensor_parallel=2,
            generated_weights=True,
            online=False,
            runs=[dict(requests={"r": self.request})],
        )

    def write(self, *roots):
        files = {
            "events.jsonl": b"\n".join(map(encode, self.events)),
            "receipts.jsonl": encode(self.receipt),
            "result.json": encode(self.result),
        }
        with (
            tarfile.open(self.root / "infer-1.tgz", "w:gz") as stream,
            (self.root / "infer-1.sha256").open("w") as manifest,
        ):
            for root in roots or ["infer/trial"]:
                for name, blob in files.items():
                    info = tarfile.TarInfo(root + "/" + name)
                    info.size = len(blob)
                    stream.addfile(info, io.BytesIO(blob))
                    manifest.write(hashlib.sha256(blob).hexdigest() + "  " + info.name + "\n")

    def read(self):
        return capture_inference(self.root, "infer-1", "trial")

    def test_preserve_original_target_and_unknown_rank(self):
        self.write("infer/round/trial")
        sources, metadata, cases = self.read()
        self.assertEqual(sources, {None: self.events})
        self.assertEqual(metadata["requests"], 1)
        self.assertTrue(metadata["generated_weights"])
        self.assertEqual(
            cases, [(("FIRST_OUTPUT", 1), self.events[0]), (("LAST_OUTPUT", 1), self.events[2])]
        )

    def test_checkpoint_and_delivery_evidence(self):
        self.result.update(generated_weights=False, model="checkpoint", revision="1" * 40)
        self.write()
        _, metadata, _ = self.read()
        self.assertFalse(metadata["generated_weights"])
        self.assertEqual(metadata["revision"], "1" * 40)
        self.result["revision"] = "main"
        self.write()
        with self.assertRaisesRegex(ValueError, "model provenance"):
            self.read()
        self.result["delivery"]["queue_drops"] = 1
        self.write()
        with self.assertRaisesRegex(ValueError, "trial failed"):
            self.read()

    def test_same_size_mutation_or_ambiguous_run(self):
        self.write("infer/first/trial", "infer/second/trial")
        with self.assertRaisesRegex(ValueError, "one inference run"):
            self.read()
        self.write()
        manifest = self.root / "infer-1.sha256"
        manifest.write_text("0" * 64 + manifest.read_text()[64:])
        with self.assertRaisesRegex(ValueError, "digest"):
            self.read()

    def test_receipt_drop_or_missing_source(self):
        self.receipt.update(dropped=1)
        self.write()
        with self.assertRaisesRegex(ValueError, "incomplete inference stream"):
            self.read()
        self.receipt.update(dropped=0, source="unknown")
        self.write()
        with self.assertRaisesRegex(ValueError, "receipt identity"):
            self.read()

    def test_reject_ambiguous_receipts_and_duplicate_json_keys(self):
        with self.assertRaisesRegex(ValueError, "duplicate JSON field"):
            read_stream(b'{"closed":false,"closed":true}\n')
        for receipts in (
            [self.receipt, dict(self.receipt, closed=False)],
            [dict(self.receipt, closed=1)],
            [dict(self.receipt, sent=True)],
        ):
            with self.assertRaisesRegex(ValueError, "receipt counters or ordering"):
                check_streams("trial", self.events, receipts)

    def test_wrong_job_or_sequence_gap(self):
        self.events[-1]["job_id"] = "unrelated"
        self.write()
        with self.assertRaisesRegex(ValueError, "wrong stream"):
            self.read()
        self.events[-1]["job_id"] = "trial"
        self.events[-1]["id"]["sequence"] = 4
        self.write()
        with self.assertRaisesRegex(ValueError, "sequence"):
            self.read()

    def test_wrong_output_position_or_host_time(self):
        self.events[1]["workload_phase"]["token_index"] = "0"
        self.write()
        with self.assertRaisesRegex(ValueError, "output progression"):
            self.read()
        self.events[1]["workload_phase"]["token_index"] = "1"
        self.request["output_ns"][1] += 1
        self.write()
        with self.assertRaisesRegex(ValueError, "timestamps"):
            self.read()

    def test_archive_selection_cannot_escape(self):
        for stem in ("../infer-1", "infer-1.tgz", "infer-22"):
            with self.assertRaisesRegex(ValueError, "invalid inference path"):
                capture_inference(self.root, stem, "trial")


if __name__ == "__main__":
    unittest.main()
