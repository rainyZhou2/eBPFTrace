# SPDX-License-Identifier: Apache-2.0
from copy import deepcopy
import hashlib
from pathlib import Path
import struct
import sys
import tempfile
import time
import unittest

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "benchmark/fleet"), str(ROOT / "benchmark/diagnosis")]

from assurance import config, digest, encoded, file_digest, save
from multihost.collect import collect
from multihost.evidence_binding import inspect_archive_bytes, verify_bound_slots, verify_evidence_set
from multihost.layout_spec import migrate_scale_plan, resolve_layout
from multihost.plan import prepare, validate_lease
from multihost.test_multihost import MultiHost
from multihost.test_training import allocation
from multihost.training import layout


def _encode_varint(value):
    out = bytearray()
    while value >= 0x80:
        out.append((value & 0x7F) | 0x80)
        value >>= 7
    out.append(value)
    return bytes(out)


def _proto_str(field_no, text):
    raw = text.encode("utf-8")
    return _encode_varint((field_no << 3) | 2) + _encode_varint(len(raw)) + raw


def _proto_uint(field_no, value):
    return _encode_varint(field_no << 3) + _encode_varint(value)


def _proto_bytes(field_no, raw):
    return _encode_varint((field_no << 3) | 2) + _encode_varint(len(raw)) + raw


def build_node_archive(archive_uuid, tenant, job_id, run_id, host_id, boot_id, inventory_digest=""):
    meta = b"".join(
        [
            _proto_str(1, archive_uuid),
            _proto_str(2, tenant),
            _proto_str(3, job_id),
            _proto_str(4, run_id),
            _proto_str(5, "sess-" + host_id),
            _proto_str(6, host_id),
            _proto_str(7, boot_id),
            _proto_str(8, "gen-1"),
            _proto_str(18, inventory_digest),
        ]
    )
    header = b"ETRACE01" + struct.pack("<HHI16s", 1, 0, 0, b"\x00" * 16)
    meta_sha = hashlib.sha256(meta).digest()
    frame1_hdr = struct.pack("<HHIQQQ32s", 1, 1, 64, 1, len(meta), len(meta), meta_sha)
    entry = b"".join(
        [
            _proto_uint(1, 1),
            _proto_uint(2, 32),
            _proto_uint(3, 1),
            _proto_uint(7, len(meta)),
            _proto_uint(8, len(meta)),
            _proto_bytes(9, meta_sha),
            _proto_uint(10, 1),
        ]
    )
    index_body = b"".join(
        [
            _proto_bytes(1, entry),
            _proto_str(2, archive_uuid),
            _proto_str(3, tenant),
            _proto_str(4, job_id),
            _proto_str(5, run_id),
        ]
    )
    dir_offset = 32 + 64 + len(meta)
    index_sha = hashlib.sha256(index_body).digest()
    dir_hdr = struct.pack("<HHIQQQ32s", 255, 1, 64, 2, len(index_body), len(index_body), index_sha)
    dir_frame = dir_hdr + index_body
    prefix = header + frame1_hdr + meta + dir_frame
    total_bytes = len(prefix) + 96
    footer = (
        b"ETEND001"
        + struct.pack("<QQQ", dir_offset, len(dir_frame), total_bytes)
        + hashlib.sha256(dir_frame).digest()
        + hashlib.sha256(prefix).digest()
    )
    return prefix + footer


class EvidenceBindingAndLayoutTests(unittest.TestCase):
    def test_canonical_slot_binding_rules(self):
        ranks = list(range(4))
        a, b = ("node0", "epoch1"), ("node1", "epoch1")
        bindings = [(0, a), (1, a), (2, b), (3, b)]
        self.assertEqual(verify_bound_slots(ranks, bindings, [a, b], [a, b]), "BOUND")
        self.assertEqual(verify_bound_slots(ranks, bindings, [a], [a]), "MISSING")
        self.assertEqual(verify_bound_slots(ranks, bindings[:-1], [a, b], [a, b]), "MISSING")
        self.assertEqual(verify_bound_slots(ranks, bindings, [a, b], [a, a, b]), "INVALID")
        self.assertEqual(verify_bound_slots(ranks, bindings, [a], [("other", "epoch1")]), "INVALID")
        aux = ("ntp-observer", "epoch1")
        self.assertEqual(verify_bound_slots(ranks, bindings, [a, b, aux], [a, b, aux], [aux]), "BOUND")
        self.assertEqual(verify_bound_slots(ranks, bindings, [a, b], [a, b], [a]), "INVALID")

    def test_b01_to_b06_collect_and_verify_evidence_set(self):
        fixture = MultiHost()
        fixture.setUp()

        def run_case(clock_keys, *, use_golden_cpu=False, bindings=None, gaps_by_source=None, bad_boot=False):
            with tempfile.TemporaryDirectory() as temp:
                root = Path(temp).resolve() / "case"
                ids = prepare(fixture.lease, fixture.workload, root, 30)
                key = {k: ids[k] for k in ("run_id", "attempt_id")}
                inv_digest = ids["inventory_digest"]

                def dump(name, items):
                    (root / name).write_bytes(b"".join(encoded(row) for row in items))

                receipts = []
                for i in range(2):
                    path = root / f"node-{i}.etrace"
                    if use_golden_cpu:
                        path.write_bytes((ROOT / "test/toolkit/golden/wait.etrace").read_bytes())
                    else:
                        boot = "wrong-boot" if (bad_boot and i == 1) else f"b{i}"
                        path.write_bytes(
                            build_node_archive(
                                f"{i + 1:032x}",
                                "t",
                                "j",
                                ids["run_id"],
                                f"n{i}",
                                boot,
                                inv_digest,
                            )
                        )
                    for phase in ("Prepare", "Arm", "Capture", "Seal", "Collect", "Close"):
                        receipts.append(
                            dict(
                                **key,
                                node_uid=f"n{i}",
                                phase=phase,
                                accepted=True,
                                bundle_digest=file_digest(path),
                                size_bytes=path.stat().st_size,
                                restored=True,
                            )
                        )
                dump("capture_receipts.jsonl", receipts)
                observed = []
                for entry in fixture.lease["ranks"]:
                    r = entry["rank"]
                    proc = dict(**entry, host_tgid=100 + r, birth=4)
                    observed.append(
                        dict(
                            **key,
                            tenant="t",
                            job_id="j",
                            rank=r,
                            monitor=dict(**proc, source="node"),
                            workload=dict(
                                **proc,
                                source="app",
                                source_instance=f"rank-{r}",
                                submitted=True,
                                consumed=True,
                                groups=fixture.lease["groups"],
                            ),
                        )
                    )
                dump("group_membership.jsonl", observed)
                if bindings is not None:
                    dump("source_bindings.jsonl", [dict(**key, **row) for row in bindings])
                sources = [dict(source=k, epoch="epoch") for k in clock_keys]
                save(
                    root / "cut.json",
                    dict(**key, sources=sources, begin_ns=10, end_ns=30, cutoff_ns=100, clock_domain="UTC"),
                )
                gaps_map = gaps_by_source or {}
                dump(
                    "clock.jsonl",
                    [
                        dict(
                            **key,
                            **source,
                            sample_age_ns=1,
                            synced=True,
                            continuous=True,
                            watermark_closed=True,
                            durable_seq=4,
                            last_seq=3,
                            received_ns=50,
                            clock_domain="UTC",
                            start_latest_ns=9,
                            end_earliest_ns=31,
                            gaps=gaps_map.get(source["source"], []),
                        )
                        for source in sources
                    ],
                )
                return collect(root)

        # B01: 4 bound ranks, 2 distinct node archives matching host/boot/run, full clocks -> COLLECTED
        b01 = run_case(["rank-0", "rank-1", "rank-2", "rank-3"])
        self.assertEqual(b01["status"], "COLLECTED")
        self.assertEqual(b01["binding"]["grade"], "COLLECTED")

        # B02: missing required rank clocks -> MISSING (never COLLECTED)
        b02 = run_case(["rank-0"])
        self.assertEqual(b02["status"], "MISSING")
        self.assertEqual(b02["binding"]["grade"], "MISSING")
        self.assertTrue(b02["binding"]["missing"])

        # B03: unrelated clock source or wrong boot in archive -> INVALID (ValueError)
        with self.assertRaises(ValueError):
            run_case(["unrelated"])
        with self.assertRaises(ValueError):
            run_case(["rank-0", "rank-1", "rank-2", "rank-3"], bad_boot=True)

        # B04: two hosts each sharing one node clock across two local ranks
        shared_bindings = [
            dict(rank=0, source_instance="rank-0", clock_source="n0-clock", clock_epoch="epoch"),
            dict(rank=1, source_instance="rank-1", clock_source="n0-clock", clock_epoch="epoch"),
            dict(rank=2, source_instance="rank-2", clock_source="n1-clock", clock_epoch="epoch"),
            dict(rank=3, source_instance="rank-3", clock_source="n1-clock", clock_epoch="epoch"),
        ]
        b04 = run_case(["n0-clock", "n1-clock"], bindings=shared_bindings)
        self.assertEqual(b04["status"], "COLLECTED")
        b04_missing = run_case(["n0-clock", "n1-clock"], bindings=shared_bindings[:-1])
        self.assertEqual(b04_missing["status"], "MISSING")

        # B05: identical synthetic CPU archive copied to both nodes -> rejected as INVALID
        with self.assertRaises(ValueError):
            run_case(["rank-0", "rank-1", "rank-2", "rank-3"], use_golden_cpu=True)

        # B06: touching boundary gap [30, 35) outside [10, 30) passes, 1ns internal gap [19, 20) degrades to MISSING
        b06_touch = run_case(
            ["rank-0", "rank-1", "rank-2", "rank-3"],
            gaps_by_source={"rank-0": [[5, 10], [30, 35]]},
        )
        self.assertEqual(b06_touch["status"], "COLLECTED")
        b06_hole = run_case(
            ["rank-0", "rank-1", "rank-2", "rank-3"],
            gaps_by_source={"rank-2": [[19, 20]]},
        )
        self.assertEqual(b06_hole["status"], "MISSING")

    def test_b07_and_b08_layout_resolution_and_model_parallel_rejection(self):
        ref = config(ROOT / "benchmark/fleet/scale-v1.json")
        w, lease = allocation(128, "TP")
        for kind, blocks in [
            ("tp", [list(range(i, i + 8)) for i in range(0, 1024, 8)]),
            ("dp", [list(range(i, 1024, 8)) for i in range(8)]),
        ]:
            for j, block in enumerate(blocks):
                lease["groups"].append(dict(group_uuid=kind + str(j), membership_epoch="1", ranks=block, kind=kind))

        # Unmigrated model_parallel in required_groups is rejected cleanly before reservation
        bad_unmigrated = deepcopy(w)
        bad_unmigrated["job"] = deepcopy(ref["job"])
        lease_unmigrated = deepcopy(lease)
        lease_unmigrated["workload_digest"] = digest(encoded(bad_unmigrated))
        with self.assertRaises(ValueError):
            validate_lease(lease_unmigrated, bad_unmigrated, 30, time.time_ns())

        # Adding a fake model_parallel entity group is rejected by BOTH validate_lease and layout
        lease_fake_group = deepcopy(lease_unmigrated)
        lease_fake_group["groups"].append(
            dict(group_uuid="model", membership_epoch="1", ranks=list(range(8)), kind="model_parallel")
        )
        with self.assertRaises(ValueError):
            validate_lease(lease_fake_group, bad_unmigrated, 30, time.time_ns())
        with self.assertRaises(ValueError):
            layout(lease_fake_group["groups"], bad_unmigrated, 0)

        # Explicit migration to TPxDP succeeds in BOTH validate_lease and layout with matching layout_digest
        migrated_plan, diff = migrate_scale_plan(ref, strategy="TP", tp_width=8, authority="scheduler")
        self.assertEqual(migrated_plan["job"]["required_groups"], ["world_all", "tp", "dp"])
        self.assertIn("required_groups", diff)
        good_w = deepcopy(w)
        good_w["job"] = deepcopy(migrated_plan["job"])
        good_lease = deepcopy(lease)
        good_lease["workload_digest"] = digest(encoded(good_w))
        validate_lease(good_lease, good_w, 30, time.time_ns())
        resolved = resolve_layout("TP", 1024, 8, good_lease["groups"], rank=10)
        topo = layout(good_lease["groups"], good_w, 10)
        self.assertEqual((topo.column, topo.replica, topo.width), (2, 1, 8))
        self.assertEqual(resolved.layout_digest, topo.layout_digest)

        # PP without explicit PP stage adapter capability reports unsupported/rejected
        with self.assertRaises(ValueError):
            resolve_layout("PP", 16, 1, good_lease["groups"][:1], capabilities=set())


if __name__ == "__main__":
    unittest.main()
