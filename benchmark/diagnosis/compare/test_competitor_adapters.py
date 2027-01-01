# SPDX-License-Identifier: Apache-2.0
import hashlib
from pathlib import Path
import sys
import unittest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))

from compare.adapters import (
    dpro,
    hta,
    nsys,
    offwaketime,
    perfetto,
    registry,
    torch_flight_recorder,
)


BOUNDS = dict(begin_ns=1_000_000, end_ns=10_000_000, tolerance_ns=50_000)
RAW_SHA = hashlib.sha256(b"raw-tool-artifact").hexdigest()


class CompetitorAdapterTests(unittest.TestCase):
    def test_registry_covers_all_six_external_competitors_with_distinct_capabilities(self):
        expected = {
            "offwaketime": offwaketime,
            "perfetto": perfetto,
            "nsys": nsys,
            "torch_flight_recorder": torch_flight_recorder,
            "hta": hta,
            "dpro": dpro,
        }
        self.assertEqual(set(registry.ADAPTERS), set(expected))
        for tool_id, mod in expected.items():
            self.assertEqual(mod.TOOL_ID, tool_id)
            self.assertIs(registry.get_normalizer(tool_id), mod)

    def test_normalizes_each_tool_preserving_null_unsupported_fields_and_conversion_losses(self):
        cases = [
            (
                "offwaketime",
                dict(
                    raw_digest=RAW_SHA,
                    raw_bytes=512,
                    task_mode="aggregate_window",
                    records=[
                        dict(
                            event_id="owt-1",
                            window="w0",
                            actor="tid:100",
                            operation="offcpu_wait",
                            relation="waker",
                            peer="tid:101",
                            begin_ns=1_000_000,
                            end_ns=10_000_000,
                            error_ns=10_000,
                        )
                    ],
                ),
                {"group", "device", "generation"},
            ),
            (
                "perfetto",
                dict(
                    raw_digest=RAW_SHA,
                    raw_bytes=1024,
                    records=[
                        dict(
                            event_id="pf-1",
                            window="w0",
                            actor="tid:200",
                            device="cpu:0",
                            operation="sched_blocked",
                            relation="woken_by",
                            peer="tid:201",
                            begin_ns=2_000_000,
                            end_ns=4_000_000,
                            error_ns=1_000,
                        )
                    ],
                ),
                {"group", "generation"},
            ),
            (
                "nsys",
                dict(
                    raw_digest=RAW_SHA,
                    raw_bytes=2048,
                    records=[
                        dict(
                            event_id="ns-1",
                            window="w0",
                            actor="pid:300",
                            group="nccl:0",
                            device="gpu:0",
                            operation="ncclAllReduce",
                            relation="kernel_launch",
                            begin_ns=2_500_000,
                            end_ns=6_000_000,
                            error_ns=2_000,
                        )
                    ],
                ),
                {"generation", "peer"},
            ),
            (
                "torch_flight_recorder",
                dict(
                    raw_digest=RAW_SHA,
                    raw_bytes=4096,
                    records=[
                        dict(
                            event_id="fr-1",
                            window="w0",
                            actor="rank:0",
                            group="pg:default",
                            device="cuda:0",
                            generation="pg_epoch:1",
                            operation="all_reduce",
                            relation="waiting_on_peer",
                            peer="rank:1",
                            rank_set=[0, 1],
                            begin_ns=3_000_000,
                            end_ns=8_000_000,
                            error_ns=5_000,
                        )
                    ],
                ),
                set(),
            ),
            (
                "hta",
                dict(
                    raw_digest=RAW_SHA,
                    raw_bytes=1536,
                    records=[
                        dict(
                            event_id="hta-1",
                            window="w0",
                            actor="rank:0",
                            group="pg:0",
                            device="gpu:0",
                            operation="ncclKernel",
                            relation="comm_Wait",
                            begin_ns=3_100_000,
                            end_ns=7_500_000,
                            error_ns=5_000,
                        )
                    ],
                ),
                {"generation", "peer"},
            ),
            (
                "dpro",
                dict(
                    raw_digest=RAW_SHA,
                    raw_bytes=3072,
                    records=[
                        dict(
                            event_id="dp-1",
                            window="w0",
                            actor="rank:0",
                            group="comm:0",
                            device="gpu:0",
                            operation="allreduce",
                            relation="critical_dep",
                            peer="rank:1",
                            begin_ns=3_200_000,
                            end_ns=7_800_000,
                            error_ns=5_000,
                        )
                    ],
                ),
                {"generation"},
            ),
        ]

        for tool_id, payload, unsupported in cases:
            with self.subTest(tool_id=tool_id):
                out = registry.normalize_tool_output(tool_id, payload, BOUNDS)
                self.assertEqual(out["origin"], "tool")
                self.assertEqual(out["normalized_count"], 1)
                self.assertTrue(out["conversion_losses"])
                ev = out["events"][0]
                for field in unsupported:
                    self.assertIsNone(ev[field])
                    self.assertEqual(ev["missing"][field], "unsupported_by_tool")

    def test_offwaketime_rejects_fabricated_per_event_timestamps_and_dpro_enforces_method_only_without_lock(self):
        with self.assertRaises(ValueError):
            registry.normalize_tool_output(
                "offwaketime",
                dict(
                    raw_digest=RAW_SHA,
                    raw_bytes=128,
                    task_mode="per_event_causal_ordering",
                    records=[
                        dict(
                            event_id="owt-fake",
                            window="w0",
                            actor="tid:1",
                            operation="offcpu_wait",
                            begin_ns=2_000_000,
                            end_ns=3_000_000,
                        )
                    ],
                ),
                BOUNDS,
            )

        self.assertEqual(dpro.DEFAULT_SUPPORT, "METHOD_ONLY")
        self.assertEqual(dpro.resolve_support({"support": "METHOD_ONLY"}), "METHOD_ONLY")
        with self.assertRaises(ValueError):
            dpro.resolve_support({"support": "SUPPORTED", "build_source": "local_fork"})
        locked = dict(
            support="SUPPORTED",
            build_source="upstream_locked",
            upstream_commit="a" * 40,
            image_digest="b" * 64,
        )
        self.assertEqual(dpro.resolve_support(locked), "SUPPORTED")

    def test_rejects_truth_leakage_and_out_of_capability_imputation(self):
        with self.assertRaises(ValueError):
            registry.normalize_tool_output(
                "perfetto",
                dict(
                    raw_digest=RAW_SHA,
                    raw_bytes=128,
                    ground_truth="rank:1",
                    records=[],
                ),
                BOUNDS,
            )
        with self.assertRaises(ValueError):
            registry.normalize_tool_output(
                "nsys",
                dict(
                    raw_digest=RAW_SHA,
                    raw_bytes=128,
                    records=[
                        dict(
                            event_id="ns-imputed",
                            window="w0",
                            actor="pid:1",
                            peer="fabricated_peer",
                            begin_ns=2_000_000,
                            end_ns=3_000_000,
                        )
                    ],
                ),
                BOUNDS,
            )


if __name__ == "__main__":
    unittest.main()
