# SPDX-License-Identifier: Apache-2.0
import hashlib
import io
import json
from pathlib import Path
import tarfile
import tempfile
import unittest

import nccl_routes as routes


def files(rank):
    pid = rank + 100
    peer = 1 - rank
    lines = [
        "Bootstrap : Using eth0",
        "NET/IB: [0] erdma_0:uverbs0:1/RoCE provider=None pciPath=/sys/devices/0000:2e:00.0 ar=0",
        "NET/IB: [1] erdma_1:uverbs1:1/RoCE provider=None pciPath=/sys/devices/0001:30:00.0 ar=0",
        "NET/IB : Using [0]erdma_0:1/RoCE [1]erdma_1:1/RoCE [RO]; OOB eth0",
        "Using network IB",
        f"ncclCommInitRankConfig comm 0xabc rank {rank} nranks 2 cudaDev 0 nvmlDev 0 busId 88000 "
        "commId 0x123 - Init COMPLETE",
    ]
    for channel in range(2):
        lines += [
            f"Channel {channel:02}/0 : {rank}[0] -> {peer}[0] [send] via NET/IB/{channel}",
            f"Channel {channel:02}/0 : {peer}[0] -> {rank}[0] [receive] via NET/IB/{channel}",
            f"NET/IB: NCCL Dev {channel} IbDev {channel} Port 1 qpn {42 + channel} mtu 5 GID 1",
        ]
    lines.append(f"comm 0xabc rank {rank} nranks 2 cudaDev 0 busId 88000 - Destroy COMPLETE")
    body = "".join(f"node{rank}:{pid}:10 [0] NCCL INFO {line}\n" for line in lines)
    row = dict(rank=rank, pid=pid, uuid=f"12340000-0000-0000-0000-00000000000{rank}", begin=10, end=120)
    return {f"{pid}.nccl.log": body.encode(), f"{rank}/windows.jsonl": json.dumps(row).encode()}


def save(root, node, content):
    with (root / f"ab16-{node}.sha256").open("w") as manifest:
        with tarfile.open(root / f"ab16-{node}.tgz", "w:gz") as stream:
            for name, data in content.items():
                entry = tarfile.TarInfo("ab16/" + name)
                entry.size = len(data)
                stream.addfile(entry, io.BytesIO(data))
                manifest.write(f"{hashlib.sha256(data).hexdigest()}  {entry.name}\n")


class NcclRoutes(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        for i in range(2):
            save(self.root, i, files(i))

    def audit(self):
        return routes.audit(self.root, "ab16", ["erdma_0:1", "erdma_1:1"], width=1)

    def test_single_visible_rank_log_matches_host(self):
        hosts = [files(i) for i in range(2)]
        for rank, data in enumerate(hosts):
            name = f"{rank}/windows.jsonl"
            data[name] = json.dumps(dict(json.loads(data[name]), host=f"node{rank}")).encode()

        def verify():
            return routes.audit_nodes("ab16", ["erdma_0:1", "erdma_1:1"], hosts.__getitem__,
                                      width=1, single_visible_gpu=True)

        self.assertEqual(verify()["comm_id"], "0x123")
        hosts[1]["1/windows.jsonl"] = hosts[1]["1/windows.jsonl"].replace(b"node1", b"node0")
        with self.assertRaises(ValueError):
            verify()

    def test_two_devices_and_socket_bootstrap(self):
        report = self.audit()
        self.assertEqual(report["status"], "NCCL_IB_ROUTES_VERIFIED")
        self.assertEqual(report["connections"], 4)
        self.assertFalse(report["hardware_accepted"])
        self.assertEqual(len(report["ports"]), 4)
        for port in report["ports"]:
            self.assertEqual((port["send"], port["receive"], port["send_qps"]), (1, 1, 1))

    def test_socket_fallback_mixed_peers_and_lifetime(self):
        for original, replacement in (
            (b"Using network IB", b"Using network Socket"),
            (b"Using network IB", b"Using network IB\nnode0:100:10 [0] NCCL INFO Using network Socket"),
            (b"NET/IB/1", b"NET/Socket/1"),
            (b"NET/IB/1", b"NET/IB/0"),
            (b"NET/IB/1", b"NET/IB/3"),
            (b"erdma_0:1", b"rxe0:1"),
            (b"erdma_0:1", b"erdma_1:1"),
            (b"Channel 00/0", b"Channel 03/0"),
            (b"[send]", b"[receive]"),
            (b"qpn 42", b"qpn 0"),
            (b"IbDev 1", b"IbDev 0"),
            (b"commId 0x123", b"commId 0x456"),
            (b"node0:100", b"node0:101"),
            (b"Destroy COMPLETE", b"Abort COMPLETE"),
        ):
            with self.subTest(replacement=replacement):
                content = files(0)
                key = "100.nccl.log"
                self.assertIn(original, content[key])
                content[key] = content[key].replace(original, replacement, 1)
                save(self.root, 0, content)
                with self.assertRaises(ValueError):
                    self.audit()

    def test_workload_and_archive_binding(self):
        for key in ("pid", "uuid", "rank"):
            with self.subTest(key=key):
                content = files(0)
                row = json.loads(content["0/windows.jsonl"])
                row[key] = json.loads(files(1)["1/windows.jsonl"])[key]
                content["0/windows.jsonl"] = json.dumps(row).encode()
                save(self.root, 0, content)
                with self.assertRaises(ValueError):
                    self.audit()
        manifest = self.root / "ab16-1.sha256"
        manifest.write_text("0" * 64 + manifest.read_text()[64:])
        save(self.root, 0, files(0))
        with self.assertRaisesRegex(ValueError, "digest mismatch"):
            self.audit()

    def test_reject_post_destroy_routes(self):
        content = files(0)
        lines = content["100.nccl.log"].splitlines(keepends=True)
        lines.insert(-3, lines.pop())
        content["100.nccl.log"] = b"".join(lines)
        save(self.root, 0, content)
        with self.assertRaisesRegex(ValueError, "route after communicator destruction"):
            self.audit()

    def probes(self):
        pairs = []
        for node in range(2):
            for i, pci in enumerate(("0000:2e:00.0", "0001:30:00.0")):
                device = dict(name=f"erdma_{i}", port=1, driver="erdma", pci=pci, state="4: ACTIVE",
                              link="Ethernet", counter_source="erdma_bytes")
                before = dict(status="PROBED", version=1, job="ab16", mode="rdma", host=f"node{node}",
                              boot=f"boot{node}", begin_ns=1, end_ns=2, device=device, counters=dict(xmit=2, rcv=1))
                after = dict(before, begin_ns=130, end_ns=131, counters=dict(xmit=17, rcv=99))
                a, b = (self.root / f"node{node}-{i}-{phase}" for phase in ("before", "after"))
                a.write_text(json.dumps(before))
                b.write_text(json.dumps(after))
                pairs.append([a, b])
        return pairs

    def test_archived_probes_match_their_hosts_and_external_records(self):
        pairs = self.probes()

        def attach(node):
            content = files(node)
            for index, pair in enumerate(pairs[2 * node:2 * node + 2]):
                for phase, path in zip(("before", "after"), pair):
                    content[f"counters/erdma_{index}-{phase}.json"] = path.read_bytes()
            save(self.root, node, content)

        attach(0)
        with self.assertRaises(ValueError):
            self.audit()
        attach(1)
        self.assertTrue(self.audit()["port_activity_correlated"])
        path = pairs[0][1]
        row = json.loads(path.read_bytes())
        row["counters"]["rcv"] += 1
        path.write_text(json.dumps(row))
        with self.assertRaisesRegex(ValueError, "archived probes"):
            routes.audit(self.root, "ab16", ["erdma_0:1", "erdma_1:1"], width=1, probes=pairs)
        row["host"] = "node1"
        path.write_text(json.dumps(row))
        attach(0)
        with self.assertRaises(ValueError):
            self.audit()

    def test_ports_must_bracket_workload_and_match_pci(self):
        pairs = self.probes()
        a, b = pairs[-1]
        before, after = (json.loads(p.read_bytes()) for p in (a, b))

        def measured():
            return routes.audit(self.root, "ab16", ["erdma_0:1", "erdma_1:1"], width=1, probes=pairs)

        report = measured()
        self.assertTrue(report["port_activity_correlated"])
        self.assertEqual(report["ports"][0]["raw_counter_delta"], dict(xmit=15, rcv=98))
        for field, value in (("begin_ns", 117), ("job", "other"), ("boot", "boot0"),
                             ("counters", dict(xmit=2, rcv=99))):
            with self.subTest(field=field):
                b.write_text(json.dumps(dict(after, **{field: value})))
                with self.assertRaises(ValueError):
                    measured()
        for path, row in ((a, before), (b, after)):
            path.write_text(json.dumps(dict(row, device=dict(row["device"], pci="0001:31:00.0"))))
        with self.assertRaisesRegex(ValueError, "PCI"):
            measured()
