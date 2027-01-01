# SPDX-License-Identifier: Apache-2.0
from io import BytesIO, StringIO
import json
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import run_send
import send_node


def messages(node, sender):
    sending = node == sender
    host = f"node{node}"
    yield dict(kind="ready", host=host, role="send" if sending else "recv", job="jet-02")
    if not sending:
        yield dict(kind="listening")
    yield dict(kind="endpoint", host=host, instance=str(node) * 32, lifetime=10, qp=9 + node, dest_qpn=10 - node,
               qp_port=0, port=1, query_rc=0, state=3, cm_port=1, device_rc=0, port_rc=0, port_count=1,
               state_port=4, link_layer=2)
    yield dict(kind="receipt", bytes=list(range(175))) if sending else dict(kind="posted")
    yield dict(kind="done", bytes=4096, dropped=0)
    yield dict(kind="closed", events=3, exit=0)


def replay(sender=0, node=0, kind="endpoint", **edits):
    children = []
    for i in range(2):
        stream = BytesIO()
        for row in messages(i, sender):
            if i == node and row["kind"] == kind:
                row.update(edits)
            stream.write(json.dumps(row).encode() + b"\n")
        stream.seek(0)
        children.append(SimpleNamespace(stdout=stream, stdin=BytesIO()))
    with patch.object(run_send.secrets, "randbits", return_value=9):
        run_send.relay(children, StringIO(), "jet-02", sender)
    return [[json.loads(line) for line in child.stdin.getvalue().splitlines()] for child in children]


class SendTest(unittest.TestCase):
    def test_exchange_both_directions(self):
        for sender in (0, 1):
            for port in (0, 1):
                streams = replay(sender=sender, qp_port=port)
                tx, rx = streams[sender], streams[1 - sender]
                self.assertEqual(tx[0], rx[0])
                self.assertEqual([r["kind"] for r in tx], ["start", "endpoint", "posted", "finish"])
                self.assertEqual([r["kind"] for r in rx], ["start", "endpoint", "receipt", "finish"])
                self.assertEqual((tx[1]["qp"], rx[1]["qp"]), (10 - sender, 9 + sender))
                self.assertEqual(rx[2]["bytes"], list(range(175)))

    def test_unconfirmed_route(self):
        for field, value in (("qp_port", 2), ("cm_port", 0), ("dest_qpn", 99), ("state", 2), ("port_count", 2),
                             ("query_rc", 5), ("device_rc", 5), ("port_rc", 5), ("state_port", 2), ("link_layer", 1)):
            for node in (0, 1):
                with self.subTest(field=field, node=node), self.assertRaises(run_send.Unavailable):
                    replay(node=node, **{field: value})

    def test_stale_endpoint_and_corrupt_capture(self):
        for stage, changes in (("ready", dict(job="jet-01")), ("endpoint", dict(lifetime=9)),
                               ("endpoint", dict(instance="1" * 32)), ("endpoint", dict(qp=True)),
                               ("receipt", dict(bytes=[0] * 174)), ("receipt", dict(bytes=[256] * 175)),
                               ("done", dict(dropped=1)), ("closed", dict(events=2))):
            with self.subTest(stage=stage, changes=changes), self.assertRaises(ValueError):
                replay(kind=stage, **changes)

    def test_two_private_peers_required(self):
        self.assertEqual(run_send.addresses(["172.16.0.1", "172.16.0.2"]), ["172.16.0.1", "172.16.0.2"])
        for peer in ("172.16.0.1", "172.32.0.1", "127.0.0.1", "169.254.1.1", "::1"):
            with self.assertRaises(ValueError):
                run_send.addresses(["172.16.0.1", peer])

    def test_retrieve_peer_after_partial_failure(self):
        nodes = []
        journal = StringIO()

        def retrieve(job, node):
            nodes.append((job, node))
            if node == 0:
                raise OSError("unavailable")

        with self.assertRaisesRegex(ValueError, "missing verified archives"):
            run_send.collect(retrieve, "jet-02", 2, journal)
        self.assertEqual(nodes, [("jet-02", 0), ("jet-02", 1)])
        self.assertEqual(json.loads(journal.getvalue()), {"node": 0, "fetch_error": "OSError"})

    def test_chrony_calibration(self):
        clock = ("System time : 0.001 seconds fast of NTP time\nRoot dispersion : 0.002 seconds\n"
                 "Root delay : 0.040 seconds\nLeap status : Normal\n")
        self.assertEqual(send_node.uncertainty(clock), 23_000_000)
        for invalid in ("", clock.replace("Normal", "Not synchronised"), clock.replace("0.040", "1.01"),
                        clock.replace("0.002", "nan")):
            with self.assertRaises(ValueError):
                send_node.uncertainty(invalid)


if __name__ == "__main__":
    unittest.main()
