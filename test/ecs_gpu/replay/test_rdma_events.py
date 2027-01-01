# SPDX-License-Identifier: Apache-2.0
"""Synthetic archives for offline RC SEND replay contract tests."""

import base64
import hashlib
import io
from pathlib import Path
import tarfile
import tempfile
import unittest

from inputs import encode
from rdma_events import capture_rdma, verify_rdma

TOKEN = "01" * 16
CLOCK = (
    b"Leap status : Normal\nSystem time : 0 seconds\nRoot dispersion : 0.000000001 seconds\n"
    b"Root delay : 0 seconds\n"
)


def resource(kind, scope, data):
    return dict(
        kind=kind,
        scope=scope,
        generation="1",
        opaque_id=base64.b64encode(data).decode(),
    )


def event(source, seq, host, time, **fields):
    return dict(
        id=dict(source_instance=source, sequence=seq),
        host_id=host,
        job_id="trial",
        stamp=dict(domain="unix", normalized_ns=time, calibration_epoch=1, uncertainty_ns=1),
        **fields,
    )


def endpoint(host):
    return resource("rdma_qp", host, encode([host, 1, 9]))


def records(host, incoming):
    marker = resource("rdma_wr", host, encode([host, "erdma_0", 1, 9, 1, incoming]))
    verbs = [
        event(
            host,
            i,
            host,
            i * 10,
            provider="etrace-rdma",
            resources=[marker],
            rdma=dict(action=action, outcome="SATISFIED"),
        )
        for i, action in enumerate(("POST", "COMPLETION", "WAITER_RESUME"), 1)
    ]
    segment = dict(
        src=endpoint("tx"),
        dst=endpoint("rx"),
        operation="SEND",
        wr_id=1,
        wr_generation=1,
        channel=0,
        segment=1,
        bytes=4096,
        direction="initiator_to_peer",
        transfer_id=TOKEN,
        connection_epoch=1,
        transport="RDMA",
        exclusive_cq=True,
        signaled=True,
        outcome="SATISFIED",
    )
    key = resource("rdma_transfer", "trial", TOKEN.encode())
    if incoming:
        stages = [
            ("REMOTE_VISIBLE", "recv_cqe", [key]),
            ("REMOTE_CONSUME", "consumed", [key, marker]),
        ]
    else:
        stages = [("LOCAL_POST", "posted", [key])]
    batches = []
    for seq, (stage, proof, resources) in enumerate(stages, 1):
        part = dict(segment, stage=stage, proof=proof)
        if incoming:
            part["previous"] = dict(
                source_instance="transport-tx" if seq == 1 else "transport-rx",
                sequence=1,
            )
        row = event(
            "transport-" + host,
            seq,
            host,
            (seq + int(incoming)) * 10,
            provider="etrace-transport",
            resources=resources,
            transfer_segment=part,
        )
        batches.append(dict(batch_id=f"{host}-{seq}", events=[row]))
    return verbs, batches


class RdmaEvents(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.write(0, True)
        self.write(1, False)

    def write(self, index, incoming, fault=None):
        host = "rx" if incoming else "tx"
        device = dict(
            name="erdma_0",
            pci="0000:24:00.0",
            driver="erdma",
            state="4: ACTIVE",
            port=1,
            link="Ethernet",
            counter_source="erdma_bytes",
        )
        probe = dict(
            version=1,
            status="PROBED",
            job="trial",
            host=host,
            boot=host + "-boot",
            mode="rdma",
            device=device,
            counters=dict(xmit=0, rcv=0),
            begin_ns=1,
            end_ns=2,
        )
        after = dict(probe, begin_ns=100, end_ns=101, counters=dict(xmit=4096, rcv=4096))
        verbs, batches = records(host, incoming)
        if fault == "gap":
            verbs[1]["id"]["sequence"] = 4
        payload = bytes((ord(TOKEN[i % 32]) + i) & 255 for i in range(4096))
        files = {
            "before.json": encode(probe),
            "after.json": encode(after),
            "before.clock": CLOCK,
            "after.clock": CLOCK,
            "payload.bin": payload if fault != "payload" else bytes(4096),
            "verbs.jsonl": b"\n".join(map(encode, verbs)),
            "transfer.jsonl": b"\n".join(map(encode, batches)),
            "result.json": encode(
                dict(
                    kind="closed",
                    exit=0,
                    events=3,
                    before_error_ns=2 if fault == "clock" else 1,
                    after_error_ns=1,
                )
            ),
        }
        stem = self.root / f"trial-{index}"
        with (
            tarfile.open(stem.with_suffix(".tgz"), "w:gz") as stream,
            stem.with_suffix(".sha256").open("w") as manifest,
        ):
            for name, blob in files.items():
                info = tarfile.TarInfo("trial/" + name)
                info.size = len(blob)
                stream.addfile(info, io.BytesIO(blob))
                digest = hashlib.sha256(blob).hexdigest() if fault != "digest" else "0" * 64
                manifest.write(digest + "  " + info.name + "\n")

    def test_reverse_direction_and_immutable_edges(self):
        sources, data, cases, endpoints, bounds = capture_rdma(self.root, "trial")
        self.assertEqual(data["events"], 9)
        self.assertEqual(bounds, (9, 31))
        self.assertEqual(cases[1][1]["id"], dict(source_instance="transport-rx", sequence=2))
        post, visible, consumed = sources["LOCAL_POST"][0], cases[0][1], cases[1][1]
        metadata = dict(graph_revision="3", snapshot_ref="ref", status="COMPLETE", truncated=False)
        report = dict(
            metadata,
            job_id="trial",
            target=consumed["id"],
            coverage=dict(rejected_events=0, accepted_events=9),
        )
        edges = [
            dict(
                prerequisite=a["id"],
                dependent=b["id"],
                grade="SEMANTIC",
                relation="RELATION_TRANSFER_PAIR",
            )
            for a, b in [(post, visible), (visible, consumed)]
        ]

        def check():
            for (stage, index), event_row in cases:
                folder = self.root / f"{stage}-{index}"
                folder.mkdir(exist_ok=True)
                (folder / "report.json").write_bytes(encode(dict(report, target=event_row["id"])))
                (folder / "edges0.json").write_bytes(
                    encode(dict(metadata, next_offset=None, edges=edges[:index]))
                )
            return verify_rdma(self.root, "trial", sources, cases, endpoints)

        result = check()
        self.assertEqual(result["bytes"], 4096)
        self.assertFalse(result["hardware_accepted"])
        for edge in edges:
            edge["grade"] = "INFERRED"
            with self.assertRaisesRegex(ValueError, "semantic transfer edge"):
                check()
            edge["grade"] = "SEMANTIC"
        report["coverage"]["rejected_events"] = 1
        with self.assertRaisesRegex(ValueError, "incomplete Query"):
            check()

    def test_reject_corruption_and_invalid_receipts(self):
        for fault in ("clock", "gap", "payload", "digest"):
            self.write(0, True, fault)
            with self.subTest(fault=fault), self.assertRaises(ValueError):
                capture_rdma(self.root, "trial")
        self.write(0, False)
        with self.assertRaisesRegex(ValueError, "duplicate endpoint role"):
            capture_rdma(self.root, "trial")
