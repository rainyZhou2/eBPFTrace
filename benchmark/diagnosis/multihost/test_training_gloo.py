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
