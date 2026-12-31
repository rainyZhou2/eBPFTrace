# SPDX-License-Identifier: Apache-2.0
"""Local numerical regression for tensor shards; no hardware or timing verdict."""

from datetime import timedelta
import importlib.util
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from multihost.training import layout, training_model, train_loss


def worker(rank, rendezvous):
    import torch
    import torch.distributed as dist

    torch.set_num_threads(1)
    dist.init_process_group(
        "gloo", init_method=rendezvous, rank=rank, world_size=2, timeout=timedelta(seconds=30)
    )
    try:
        workload = dict(job=dict(expected_world_size=2), strategy="TP")
        groups = [
            dict(kind=kind, group_uuid=kind, membership_epoch="1", ranks=[0, 1])
            for kind in ("world_all", "tp")
        ]
        topology = layout(groups, workload, rank)
        model, tp = training_model(torch, dist, torch.device("cpu"), topology, 71, 30)
        data = torch.randn(4, 256)
        calls = []
        actual = train_loss(model, data, tp, topology.width, calls.append)
        actual.backward()
        if calls != ["before_collective"]:
            raise AssertionError("missing tensor hook")
        replicas = []
        for column in range(2):
            torch.manual_seed(71 + column)
            replicas.append(
                torch.nn.Sequential(
                    torch.nn.Linear(256, 128), torch.nn.ReLU(), torch.nn.Linear(128, 256, bias=False)
                )
            )
        expected = (replicas[0](data) + replicas[1](data)).square().mean()
        expected.backward()
        torch.testing.assert_close(actual.detach() * 2, expected.detach())
        for shard, full in zip(model.parameters(), replicas[rank].parameters()):
            torch.testing.assert_close(shard.grad, full.grad)
    finally:
        dist.destroy_process_group()


@unittest.skipUnless(importlib.util.find_spec("torch"), "requires a local CPU PyTorch installation")
class TensorShards(unittest.TestCase):
    def test_sharded_forward_and_backward_match_full_model(self):
        import torch.distributed as dist
        import torch.multiprocessing as mp

        if not dist.is_available() or not dist.is_gloo_available():
            self.skipTest("PyTorch Gloo unavailable")
        loopback = "lo0" if sys.platform == "darwin" else "lo"
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, GLOO_SOCKET_IFNAME=loopback):
            url = (Path(directory).resolve() / "store").as_uri()
            mp.spawn(worker, args=(url,), nprocs=2, join=True)

def ddp_worker(rank, url, directory, run_id, attempt_id, workload):
    import time
    import torch
    import torch.distributed as dist
    from assurance import digest, encoded, save

    torch.set_num_threads(1)
    dist.init_process_group("gloo", init_method=url, rank=rank, world_size=2, timeout=timedelta(seconds=30))
    try:
        groups = [dict(kind="world_all", group_uuid="world", membership_epoch="1", ranks=[0, 1])]
        topology = layout(groups, workload, rank)
        model, _ = training_model(torch, dist, torch.device("cpu"), topology, workload["workload_seed"], 30,
                                  gradient_as_bucket_view=workload["gradient_as_bucket_view"])
        optimizer = torch.optim.SGD(model.parameters(), lr=.001)
        times = []
        for i in range(-workload["warmup"], workload["steps"]):
            dist.barrier()
            start = time.monotonic_ns()
            optimizer.zero_grad(set_to_none=True)
            loss = train_loss(model, torch.randn(128, 256), None, 1, None)
            loss.backward()
            optimizer.step()
            if i >= 0:
                times.append(time.monotonic_ns() - start)
            if not torch.isfinite(loss).item():
                raise RuntimeError("nonfinite CPU training loss")
        checksum = torch.tensor([rank+1])
        dist.all_reduce(checksum)
        save(Path(directory) / f"rank-{rank}.json", dict(
            rank=rank, local_rank=rank, world_size=2, node_uid="local", boot_id="local-test",
            device_uuid=f"cpu-slot-{rank}", backend=dist.get_backend(), cuda=None, nccl=None,
            groups=[dict(group_uuid="world", membership_epoch="1")], clock_domain="host_monotonic",
            strategy="DDP", run_id=run_id, attempt_id=attempt_id, workload=workload,
            config_digest=digest(encoded(workload)), world_checksum=checksum.item(), injected=[],
            torch_version=str(torch.__version__), step_ns=times, final_loss=loss.item(), release_eligible=False))
    finally:
        dist.destroy_process_group()


def ddp_trial(directory, variant, steps):
    import secrets
    import torch.multiprocessing as mp
    from assurance import publish, read

    directory.mkdir(mode=0o700)
    workload = dict(strategy="DDP", synchronized_steps=True, gradient_as_bucket_view=variant,
                    steps=steps, warmup=10, workload_seed=71, job=dict(expected_world_size=2),
                    injection="none", delay_ms=0, target_ranks=[])
    url = (directory.resolve() / "store").as_uri()
    loopback = "lo0" if sys.platform == "darwin" else "lo"
    with patch.dict(os.environ, GLOO_SOCKET_IFNAME=loopback):
        mp.spawn(ddp_worker, args=(url, directory, secrets.token_hex(16), secrets.token_hex(16), workload),
                 nprocs=2, join=True)
    return publish(directory / "ranks.jsonl", b"".join(read(directory / f"rank-{r}.json") for r in range(2)))


@unittest.skipUnless(importlib.util.find_spec("torch"), "requires a local CPU PyTorch installation")
class PairedDDP(unittest.TestCase):
    def test_two_rank_rollback(self):
        import torch.distributed as dist
        from assurance import rows
        from multihost.training_effect import compare

        if not dist.is_gloo_available():
            self.skipTest("requires Gloo")
        with tempfile.TemporaryDirectory() as root:
            batches = []
            for case, variant in (("baseline", False), ("bucket", True), ("rollback", False)):
                path = Path(root) / case
                pin = ddp_trial(path, variant, 8)
                batches.append(list(rows(path / "ranks.jsonl", expected_digest=pin)))
            report = compare(*batches)
            self.assertEqual(len(report["signed_savings_ns"]), 8)
            self.assertIsNone(report["gpu_benefit_ns"])
