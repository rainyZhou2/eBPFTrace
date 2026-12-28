import pathlib
import re
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[2] / "api/proto/causality/v1"


class EvidenceContract(unittest.TestCase):
    def test_additive_contract(self):
        for filename, message, fields in (
            ("events", "Event", {"coverage_manifest": 32, "workload_phase": 35, "topology_binding": 38}),
            ("events", "Event", {"execution_scope": 16}),
            ("events", "DeviceActivity", {"coverage_heartbeat": 8}),
            ("events", "CollectiveActivity", {"bridge_id": 26}),
            ("diagnosis", "Diagnosis", {"peer_partition_impact_ns": 44, "peer_gpu_impact_upper_ns": 45}),
            ("diagnosis", "AggregateNode", {"partitions": 17}),
            ("events", "WindowInput", {"sequence_context": 11, "input_cutoff_ns": 12, "solver_policy": 13}),
            ("events", "WorkloadPhase", {"rank": 23, "global_step": 24, "rank_set_digest": 40}),
            ("service", "PlanOutcome", {"losses": 11, "event_count": 12, "duration_ns": 13}),
            ("diagnosis", "ImpactTarget", {"missing_evidence": 4, "delay_ns": 5, "benefit_ns": 6}),
        ):
            text = (ROOT / (filename + ".proto")).read_text()
            body = text.split("message " + message + " {")[1].split("\n}")[0]
            for name, number in fields.items():
                with self.subTest(message=message, field=name):
                    self.assertRegex(body, rf"\b{re.escape(name)}\s*=\s*{number};")
