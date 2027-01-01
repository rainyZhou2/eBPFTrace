# SPDX-License-Identifier: Apache-2.0
import json
from pathlib import Path
import tempfile
import unittest

import analyze
from control import network_options
from test_analyze import archive, capture, encode, lines


def inputs(variant, rank):
    files = capture(variant, rank)
    rows = analyze.read_rows(files["operations.jsonl"])
    files["operations.jsonl"] = lines(dict(row, transport="erdma") for row in rows)
    op = rows[0]
    host, boot = op["host"], f"boot-{rank}"
    fields = ("job", "variant", "rank", "nranks", "host", "pid", "gpu", "comm_digest",
              "library_sha256", "nccl", "count", "channels")
    ready = dict(ready=True, transport="erdma", **{name: op[name] for name in fields})
    files["identity.json"] = encode(dict(json.loads(files["identity.json"]), boot=boot))
    prefix = f"{host}:{op['pid']}:11 [0] NCCL INFO "
    messages = [
        "NET/IB : Using [0]erdma_0:1/RoCE [1]erdma_1:1/RoCE [RO]; OOB eth0",
        "Using network IB",
    ]
    for i, pci in enumerate(("0000:2e:00.0", "0001:30:00.0")):
        device = dict(name=f"erdma_{i}", pci=pci, port=1, driver="erdma", link="Ethernet",
                      state="4: ACTIVE", counter_source="erdma_bytes")
        before = dict(version=1, status="PROBED", mode="rdma", job=op["job"], host=host, boot=boot,
                      device=device, counters=dict(xmit=1, rcv=2), begin_ns=1, end_ns=2)
        after = dict(before, counters=dict(xmit=100, rcv=200), begin_ns=2 * 10**18, end_ns=2 * 10**18 + 1)
        files[f"counters/erdma_{i}-before.json"] = encode(before)
        files[f"counters/erdma_{i}-after.json"] = encode(after)
        messages.append(f"NET/IB: [{i}] erdma_{i}:uverbs{i}:1/RoCE pciPath=/sys/devices/{pci}")
        messages.append(f"NET/IB: NCCL Dev {i} IbDev {i} Port 1 qpn {i + 7} mtu 5")
    log = "".join(prefix + line + "\n" for line in messages)
    for line in files["nccl.log"].decode().splitlines():
        port = int("Channel 63" in line)
        if "[receive]" in line:
            port = 1 - port
        log += line.replace("NET/Socket/0", f"NET/IB/{port}") + "\n"
    log += prefix + f"comm 0xA rank {rank} nranks 2 cudaDev 0 busId 0000 - Destroy COMPLETE\n"
    files["nccl.log"] = log.encode()
    return files, ready


def cohort(root, variant, change=None):
    ranks = []
    for rank in range(2):
        files, ready = inputs(variant, rank)
        if rank == 1 and change:
            change(files, ready)
        ranks.append(ready)
        archive(root, variant, rank, files)
    name = variant + "2"
    (root / (name + ".json")).write_bytes(encode(dict(job=name, start_ns=10**18, ranks=ranks)))


class ErdMaTest(unittest.TestCase):
    def test_transport_selection_explicit_and_exact(self):
        self.assertEqual(network_options("0"), {"NCCL_IB_DISABLE": "1"})
        self.assertEqual(network_options("1")["NCCL_NET"], "IB")
        self.assertEqual(network_options("1")["NCCL_IB_HCA"], "=erdma_0:1,erdma_1:1")
        with self.assertRaises(ValueError):
            network_options("any")

    def test_bidirectional_routes_with_different_peer_interfaces(self):
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            jobs = [v + "2" for v in analyze.VARIANTS]
            for variant in analyze.VARIANTS:
                cohort(root, variant)
            with self.assertRaisesRegex(ValueError, "transport"):
                analyze.analyze(root, jobs)
            groups = analyze.analyze(root, jobs, erdma=True)["groups"]
            for group in groups.values():
                self.assertEqual(group["send_transports"][0]["1"], "NET/IB/0")
                self.assertEqual(group["receive_transports"][1]["1"], "NET/IB/1")
                report = group["erdma"]
                self.assertEqual(len(report["links"]), 4)
                self.assertEqual(len(report["ports"]), 4)
                self.assertEqual(report["send_qps"], 4)
                self.assertFalse(report["gpudirect_verified"])
                self.assertFalse(report["hardware_accepted"])

    def test_reject_mixed_or_incomplete_routes(self):
        cases = ((b"NET/IB/0", b"NET/Socket/0"), (b"Using network IB", b"Using network Socket"),
                 (b"qpn 7", b"qpn 0"), (b"cudaDev 0", b"cudaDev 1"), (b"NET/IB/1", b"NET/IB/9"),
                 (b" [receive] via ", b" [dropped] via "), (b"Destroy COMPLETE", b"Abort COMPLETE"))
        for expected, replacement in cases:
            def corrupt(files, _):
                self.assertIn(expected, files["nccl.log"])
                files["nccl.log"] = files["nccl.log"].replace(expected, replacement, 1)
            with self.subTest(replacement=replacement), tempfile.TemporaryDirectory() as raw:
                cohort(Path(raw), "vendor", corrupt)
                with self.assertRaises(ValueError):
                    analyze.audit_job(Path(raw), "vendor2", "vendor", erdma=True)

    def test_reject_missing_or_stale_inventory(self):
        cases = (lambda files, r: files.pop("counters/erdma_0-before.json"),
                 lambda files, r: files.update({"identity.json": files["identity.json"].replace(b"boot-1", b"stale")}),
                 lambda files, r: r.pop("transport"))
        for change in cases:
            with self.subTest(change=change), tempfile.TemporaryDirectory() as raw:
                cohort(Path(raw), "vendor", change)
                with self.assertRaises(ValueError):
                    analyze.audit_job(Path(raw), "vendor2", "vendor", erdma=True)

    def test_traffic_on_an_unrelated_port_cannot_replace_a_ring_route(self):
        def substitute(files, _):
            original = files["nccl.log"]
            files["nccl.log"] = original.replace(b"[receive] via NET/IB/1", b"[receive] via NET/IB/0")

        with tempfile.TemporaryDirectory() as raw:
            cohort(Path(raw), "vendor", substitute)
            with self.assertRaisesRegex(ValueError, "bidirectional Ring route"):
                analyze.audit_job(Path(raw), "vendor2", "vendor", erdma=True)
