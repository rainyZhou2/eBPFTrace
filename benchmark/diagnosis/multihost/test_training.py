# SPDX-License-Identifier: Apache-2.0
from copy import deepcopy
from pathlib import Path
import sys
import time
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from assurance import digest, encoded
from multihost.plan import validate_lease
from multihost.training import layout, visible_entry
from multihost import test_multihost


def allocation(hosts, strategy="DDP"):
    seed = test_multihost.MultiHost()
    seed.setUp()
    workload, lease = seed.workload, seed.lease
    world = hosts * 8
    workload.update(
        stage={1: "G0", 2: "G1", 8: "G2", 32: "G3", 64: "G4", 128: "G5"}[hosts], strategy=strategy
    )
    workload["job"].update(expected_world_size=world, hosts=hosts, physical_gpus_per_host=8)
    lease["groups"][0]["ranks"] = list(range(world))
    lease["ranks"] = [
        dict(
            lease["ranks"][0],
            rank=i,
            node_uid=f"n{i // 8}",
            boot_id=f"boot{i // 8}",
            local_rank=i % 8,
            device_uuid=f"GPU-aaaaaaaa-1111-2222-3333-{i:012x}",
            pci_bdf=f"0000:{i % 8 + 1:02x}:00.0",
        )
        for i in range(world)
    ]
    lease.update(workload_digest=digest(encoded(workload)), independent_device_monitor=True)
    return workload, lease


class Training(unittest.TestCase):
    def test_all_gpu_tiers_have_exact_physical_geometry(self):
        for count in (1, 2, 8, 32, 64, 128):
            workload, lease = allocation(count)
            validate_lease(lease, workload, 30, time.time_ns())
            workload["stage"] = "G5" if count == 1 else "G0"
            lease["workload_digest"] = digest(encoded(workload))
            with self.assertRaisesRegex(ValueError, "geometry"):
                validate_lease(lease, workload, 30, time.time_ns())

    def test_group_coverage_and_transpose(self):
        workload, lease = allocation(2, "TP")
        for kind, groups in (
            ("tp", [list(range(8)), list(range(8, 16))]),
            ("dp", [[i, i + 8] for i in range(8)]),
        ):
            for i, ranks in enumerate(groups):
                lease["groups"].append(
                    dict(kind=kind, ranks=ranks, group_uuid=kind + str(i), membership_epoch="1")
                )
        topology = layout(lease["groups"], workload, 10)
        self.assertEqual((topology.column, topology.replica, topology.width), (2, 1, 8))
        self.assertEqual(len(topology.memberships), 3)
        for invalid in ("alias", "overlap", "gap"):
            groups = deepcopy(lease["groups"])
            if invalid == "alias":
                groups[-1]["ranks"][-1], groups[-2]["ranks"][-1] = (
                    groups[-2]["ranks"][-1],
                    groups[-1]["ranks"][-1],
                )
            elif invalid == "overlap":
                groups[2]["ranks"][0] = 0
            else:
                groups.pop()
            with self.assertRaises(ValueError):
                layout(groups, workload, 10)

    def test_visible_set_and_monitor_required(self):
        workload, lease = allocation(2, "FSDP")
        names = [r["device_uuid"] for r in lease["ranks"][8:]]
        self.assertEqual(visible_entry(lease, 9, 1, names)["rank"], 9)
        for bad in (names + [names[0]], names[1:], [names[2], *names[1:]]):
            with self.assertRaises(ValueError):
                visible_entry(lease, 9, 1, bad)
        lease["independent_device_monitor"] = False
        with self.assertRaisesRegex(ValueError, "monitor"):
            validate_lease(lease, workload, 30, time.time_ns())


class PairedDeployment(unittest.TestCase):
    def test_forbid_bucket_change_without_synchronized_uninjected_ddp(self):
        for bad in (dict(strategy="FSDP"), dict(synchronized_steps=False), dict(gradient_as_bucket_view=1),
                    dict(delay_step=-1)):
            workload, lease = allocation(2)
            workload.update(synchronized_steps=True, gradient_as_bucket_view=True)
            workload.update(bad)
            lease["workload_digest"] = digest(encoded(workload))
            with self.assertRaises(ValueError):
                validate_lease(lease, workload, 60, time.time_ns())

    def test_three_host_four_card_trials_remain_separate_from_scale_stages(self):
        workload, lease = allocation(2)
        workload.update(stage="GPU_TRIAL", synchronized_steps=True, gradient_as_bucket_view=False)
        workload["job"].update(expected_world_size=12, hosts=3, physical_gpus_per_host=4)
        lease["ranks"] = lease["ranks"][:12]
        for i, row in enumerate(lease["ranks"]):
            row.update(node_uid=f"n{i//4}", boot_id=f"boot{i//4}", local_rank=i%4)
        lease["groups"][0]["ranks"] = list(range(12))
        lease["workload_digest"] = digest(encoded(workload))
        validate_lease(lease, workload, 60, time.time_ns())
        lease["independent_device_monitor"] = False
        with self.assertRaises(ValueError):
            validate_lease(lease, workload, 60, time.time_ns())
