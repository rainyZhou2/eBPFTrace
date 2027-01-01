# SPDX-License-Identifier: Apache-2.0
import base64
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

import probe
import review

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "test/sdk"))


def ident(kind, host, raw):
    return dict(kind=kind, scope=host, generation="1", opaque_id=base64.b64encode(raw.encode()).decode())


def point(ns):
    return dict(domain="unix", normalized_ns=ns, calibration_epoch=1)


def snapshots(host, mode="rdma"):
    device = dict(name="mlx5_0", pci="0000:24:00.0", driver="mlx5_core", state="4: ACTIVE", port=1, link="Ethernet")
    if mode == "3fs":
        device = dict(fstype="fuse.hf3fs", device=10, gpus=["2" * 32])
    before = dict(version=1, status="PROBED", job="job", host=host, boot=host + "-boot", mode=mode,
                  device=device, counters=dict(xmit=0, rcv=0), begin_ns=1, end_ns=2)
    return before, dict(before, begin_ns=200, end_ns=201, counters=dict(xmit=10, rcv=10))


def transport():
    events, edges = {}, set()
    ends = {}
    for incoming, host in enumerate(("sender", "receiver")):
        owner = str(incoming) * 32
        ends[host] = ident("rdma_qp", host, json.dumps([owner, 1, 9]))
        marker = ident("rdma_wr", host, json.dumps([owner, "mlx5_0", 1, 9, 1, bool(incoming)]))
        for i, action in enumerate(("POST", "COMPLETION", "WAITER_RESUME"), 1):
            events[owner, i] = dict(provider="etrace-rdma", host_id=host, resources=[marker], stamp=point(i * 10),
                                    rdma=dict(action=action, outcome="SATISFIED"))
    payload = dict(src=ends["sender"], dst=ends["receiver"], operation="SEND", wr_id=1, wr_generation=1, channel=0,
                   segment=1, bytes=512, direction="initiator_to_peer", transfer_id="wire", connection_epoch=1,
                   transport="RDMA", exclusive_cq=True, signaled=True, outcome="SATISFIED")
    previous = None
    for i, (stage, proof) in enumerate((("LOCAL_POST", "posted"), ("REMOTE_VISIBLE", "recv_cqe"),
                                         ("REMOTE_CONSUME", "consumed")), 1):
        key = dict(source_instance="transport-" + str(int(i > 1)) * 32, sequence=i)
        segment = dict(payload, stage=stage, proof=proof)
        if previous:
            edges.add((review.ref(previous), review.ref(key), "RELATION_TRANSFER_PAIR"))
            segment["previous"] = previous
        resources = [ident("rdma_transfer", "job", "wire")]
        if i == 3:
            resources.append(marker)
        events[review.ref(key)] = dict(id=key, host_id="receiver" if i > 1 else "sender", job_id="job",
                                       provider="etrace-transport", stamp=point(i * 10), resources=resources,
                                       transfer_segment=segment)
        previous = key
    endpoints = review.intervals("job", "rdma", [snapshots("sender"), snapshots("receiver")])
    return events, review.ref(previous), edges, endpoints


class ReviewTest(unittest.TestCase):
    def test_launch_binding_is_scoped_and_single_use(self):
        host, boot = "trainer", "trainer-boot"
        device = "a" * 32
        context = "b" * 32 + ":42"
        external = ident("cuda_external", host, "7")
        markers = [external, ident("checkpoint_gpu", host, device),
                   ident("checkpoint_process", host, f"{boot}:7:4"),
                   ident("checkpoint_stream", host, context + ":13")]
        scope = dict(host_boot_id=boot, host_tgid=18, namespace_tgid=7, pid_namespace=4,
                     process=ident("process", host, f"{boot}:18"), device=ident("gpu", host, device),
                     context=ident("cuda_context", host, context), stream=ident("cuda_stream", host, context + ":13"))
        events = {"wait": dict(resources=markers, workload_phase=dict(engine_epoch=1)),
                  "kernel": dict(resources=[external], host_id=host, execution_scope=scope)}
        review.check_launch(events, "wait", "kernel")
        with self.assertRaises(ValueError):
            review.check_launch(dict(events, reused=events["kernel"]), "wait", "kernel")
        scope["process"]["generation"] = "2"
        with self.assertRaises(ValueError):
            review.check_launch(events, "wait", "kernel")

    def test_erdma_uses_complete_native_byte_counter_pair(self):
        with tempfile.TemporaryDirectory() as temp:
            port = Path(temp)
            hw = port / "hw_counters"
            hw.mkdir()
            (hw / "hw_tx_bytes_cnt").write_text("101\n")
            with self.assertRaises(FileNotFoundError):
                probe.port_counters(port, "erdma")
            (hw / "hw_rx_bytes_cnt").write_text("102\n")
            self.assertEqual(probe.port_counters(port, "erdma"), ("erdma_bytes", {"xmit": 101, "rcv": 102}))
            with self.assertRaises(FileNotFoundError):
                probe.port_counters(port, "other")
            (hw / "hw_tx_bytes_cnt").write_text("-1\n")
            with self.assertRaises(ValueError):
                probe.port_counters(port, "erdma")
            std = port / "counters"
            std.mkdir()
            (std / "port_xmit_data").write_text("11\n")
            (std / "port_rcv_data").write_text("22\n")
            self.assertEqual(probe.port_counters(port, "mlx5_core"), ("port_data", {"xmit": 11, "rcv": 22}))

    def test_software_rdma_or_generic_fuse_is_unavailable(self):
        for change in ({"name": "rxe0"}, {"driver": "siw"}, {"pci": ""}, {"state": "1: DOWN"}):
            with self.assertRaises(ValueError):
                probe.check_hca(dict(snapshots("sender")[0]["device"], **change))
        pair = snapshots("trainer", "3fs")
        pair[0]["device"]["fstype"] = "fuse"
        with self.assertRaises(ValueError):
            review.intervals("job", "3fs", [pair])
        with patch.object(probe.sys, "platform", "linux"), patch.object(probe.os, "access", return_value=False):
            with self.assertRaises((OSError, ValueError)):
                probe.rdma("eth0", 1)

    def test_erdma_driver_and_counter_provenance(self):
        device = dict(snapshots("sender")[0]["device"], name="erdma_0", driver="erdma",
                      counter_source="erdma_bytes")
        probe.check_hca(device)
        for change in ({"name": "mlx5_0"}, {"driver": "mlx5_core"}, {"driver": "rxe"}, {"port": 2},
                       {"link": "InfiniBand"}, {"counter_source": "port_data"}, {"counter_source": None}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                probe.check_hca(dict(device, **change))

    def test_rejects_socket_unconsumed_or_stale_wr(self):
        self.assertEqual(512, review.rdma(*transport())["bytes"])
        for failure in ("socket", "completion", "wr", "traffic", "edge", "time"):
            events, key, edges, bounds = transport()
            if failure == "socket":
                events[key]["transfer_segment"]["transport"] = "Socket"
            elif failure == "completion":
                del events["0" * 32, 2]
            elif failure == "wr":
                events[key]["resources"][1] = dict(events[key]["resources"][1], generation="2")
            elif failure == "traffic":
                bounds["receiver"][1]["counters"]["rcv"] = 0
            elif failure == "edge":
                edges.pop()
            else:
                events[key]["stamp"] = point(201)
            with self.subTest(failure=failure), self.assertRaises(ValueError):
                review.rdma(events, key, edges, bounds)

    def test_query_revision_and_pagination_are_bound(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            target = dict(source_instance="node", sequence=1)
            metadata = dict(status="COMPLETE", graph_revision="7", truncated=False, snapshot_ref="snap")
            report = dict(metadata, job_id="job", target=target, coverage=dict(rejected_events=0, accepted_events=2))
            (root / "report.json").write_text(json.dumps(report))
            edge = dict(prerequisite=dict(target, sequence=2), dependent=target, grade="SEMANTIC",
                        relation="RELATION_TRANSFER_PAIR")
            page = dict(metadata, edges=[edge], next_offset=1)
            (root / "edges0.json").write_text(json.dumps(page))
            for revision in ("8", "7"):
                last = dict(metadata, graph_revision=revision, next_offset=None, edges=[])
                (root / "edges1.json").write_text(json.dumps(last))
                if revision == "8":
                    with self.assertRaises(ValueError):
                        review.Inputs().graph(root, "job")
                else:
                    self.assertEqual(len(review.Inputs().graph(root, "job")[2]), 1)

    def test_3fs_sealed_journals_require_a_real_gpu_dependency(self):
        import test_storage_capture
        from etrace_storage import export
        native = test_storage_capture.NativeStorage
        native.setUpClass()
        self.addCleanup(native.doClassCleanups)
        case = native()
        self.addCleanup(case.doCleanups)
        folder, placement = case.prepare("rpc")
        capture = case.assemble(folder, placement)
        sources = [("client", "trainer", "trainer-boot", folder / "client"),
                   ("server", "server", "boot", folder / "server"),
                   ("trainer", "trainer", "trainer-boot", folder / "trainer")]
        events = {}
        edges = set()
        for host in ("trainer", "server"):
            rows = export(capture, host=host, cluster="cluster", job="job")["events"]
            for event in rows:
                key = review.ref(event["id"])
                events[key] = event
                if "workload_phase" in event:
                    wait = key
                    edges.add((review.ref(event["workload_phase"]["boundary_ref"]), wait, "RELATION_WORKLOAD_CONSUME"))
                for prerequisite in event.get("storage_io", {}).get("accepted", []):
                    relation = {"CONSUME": "RELATION_WORKLOAD_CONSUME", "COMMIT": "RELATION_COMPLETION_ACK"}
                    edges.add((review.ref(prerequisite), key,
                               relation.get(event["storage_io"]["phase"], "RELATION_STORAGE_REQUEST")))
        bounds = review.intervals("job", "3fs", [snapshots("trainer", "3fs")])
        verdict = review.threefs(events, wait, edges, bounds, placement, sources)
        self.assertTrue(verdict["checkpoint_join"])
        self.assertFalse(verdict["gpu_dependency"])
        gpu = ("cupti", 1)
        events[gpu] = dict(host_id="trainer", provider="etrace-cupti", activity=dict(activity_kind="cuda_kernel"),
                           stamp=point(100), execution_scope=dict(host_boot_id="trainer-boot",
                           device=ident("gpu", "trainer", "2" * 32)))
        with self.assertRaisesRegex(ValueError, "semantic"):
            review.threefs(events, gpu, edges, bounds, placement, sources)
        edges.add((wait, gpu, "EXECUTION_ORDER"))
        with self.assertRaisesRegex(ValueError, "marker"):
            review.threefs(events, gpu, edges, bounds, placement, sources)
        events[wait]["stamp"]["normalized_ns"] = "17"
        with self.assertRaisesRegex(ValueError, "journal"):
            review.threefs(events, gpu, edges, bounds, placement, sources)


if __name__ == "__main__":
    unittest.main()
