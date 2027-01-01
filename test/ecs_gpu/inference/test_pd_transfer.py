# SPDX-License-Identifier: Apache-2.0
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from engines import PD, service_name
import pd_transfer as pd


def metrics(model, **values):
    rows = []
    for metric in pd.METRICS:
        tags = f'engine="0",model_name="{model}"'
        if metric == pd.EXTERNAL:
            tags += ',source="external_kv_transfer"'
        elif metric == pd.REQUESTS:
            tags += ',finished_reason="length"'
        rows.append(f"vllm:{metric}{{{tags}}} {values.get(metric, 0)}")
    return "\n".join(rows).encode()


def ticket(model, request_id):
    return dict(
        remote_engine_id=model,
        remote_request_id=f"cmpl-{request_id}-0-1abcd123",
        remote_host="10.0.0.1",
        remote_port=5600,
        tp_size=8,
        do_remote_prefill=True,
        do_remote_decode=False,
        remote_block_ids=[list(range(8))],
    )


class PDTransferTest(unittest.TestCase):
    def setUp(self):
        self.args = SimpleNamespace(
            run_id="trial",
            prefill_host="10.0.0.1",
            side_port=5600,
            prefill_port=8100,
            decode_port=8200,
        )
        self.models = [service_name(PD, "trial", i) for i in range(2)]
        self.events = []
        self.requests = []

    def record(self, event, **fields):
        self.events.append((event, fields))

    def call(self, port, deadline, payload=None, request_id=None):
        rank = (self.args.prefill_port, self.args.decode_port).index(port)
        model = self.models[rank]
        if payload is None:
            delta = {pd.REQUESTS: 1} if self.requests else {}
            if self.requests and rank == 1:
                delta.update({pd.EXTERNAL: 127, pd.BYTES: 4096, pd.TRANSFERS: 8})
            return metrics(model, **delta)
        self.assertEqual(payload["model"], model)
        self.requests.append((request_id, payload))
        result = dict(
            model=model,
            id=f"cmpl-{request_id}",
            choices=[dict(finish_reason="length")],
            usage=dict(prompt_tokens=128, completion_tokens=(1, 8)[rank]),
        )
        if rank == 0:
            result.update(kv_transfer_params=ticket(model, request_id))
        return json.dumps(result).encode()

    def test_same_request_and_exact_ticket_forwarded(self):
        with patch("pd_transfer.call", self.call):
            pd.execute(self.args, self.record)
        (first, prefill), (second, decode) = self.requests
        self.assertEqual(first, second)
        self.assertEqual(prefill["prompt"], decode["prompt"])
        self.assertEqual(decode["kv_transfer_params"], ticket(self.models[0], first))
        self.assertEqual(self.events[-1][0], "transfer_observed")
        self.assertEqual(self.events[-1][1]["delta"]["decode"][pd.BYTES], 4096)
        self.assertNotIn('"prompt"', json.dumps(self.events))

    def test_loopback_api_routes_and_headers(self):
        case = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                case.assertEqual(self.path, "/metrics")
                self.reply(case.call(self.server.server_port, 0))

            def do_POST(self):
                case.assertEqual(self.path, "/v1/completions")
                payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                self.reply(
                    case.call(self.server.server_port, 0, payload, self.headers["X-Request-Id"])
                )

            def reply(self, body):
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                return

        for role in ("prefill", "decode"):
            server = HTTPServer(("127.0.0.1", 0), Handler)
            self.addCleanup(server.server_close)
            setattr(self.args, role + "_port", server.server_port)
            thread = threading.Thread(target=server.serve_forever, args=(0.05,))
            thread.start()
            self.addCleanup(thread.join, 2)
            self.addCleanup(server.shutdown)
        with self.assertRaises(TimeoutError):
            pd.call(self.args.decode_port, time.monotonic() - 1)
        pd.execute(self.args, self.record)
        self.assertEqual(self.events[-1][0], "transfer_observed")
        self.assertEqual(self.requests[0][0], self.requests[1][0])

    def test_stale_response_is_not_forwarded_or_retried(self):
        def stale(port, deadline, payload=None, request_id=None):
            return self.call(port, deadline, payload, "stale")

        with patch("pd_transfer.call", stale), self.assertRaisesRegex(ValueError, "identity"):
            pd.execute(self.args, self.record)
        self.assertEqual(len(self.requests), 1)

    def test_invalid_handoff_never_reaches_decode(self):
        model = self.models[0]
        for override in (
            dict(remote_host="10.0.0.2"),
            dict(remote_port=5601),
            dict(remote_request_id="stale"),
            dict(remote_engine_id=self.models[1]),
            dict(remote_block_ids=[[1] * 8]),
            dict(remote_block_ids=[[True] + list(range(1, 8))]),
            dict(remote_block_ids=[]),
            dict(tp_size=4),
            dict(do_remote_prefill=1),
            dict(unexpected=True),
        ):
            with self.subTest(override=override), self.assertRaises(ValueError):
                pd.transfer_parameters(
                    dict(ticket(model, "trial"), **override), model, "trial", "10.0.0.1", 5600
                )

    def test_reject_ambiguous_or_invalid_metrics(self):
        model = self.models[0]
        raw = metrics(model)
        for bad in (
            raw + b"\n" + raw,
            raw.split(b"\n", 1)[1],
            raw.replace(b" 0", b" NaN"),
            raw.replace(b" 0", b" -1"),
            raw.replace(b" 0", b" 1.5"),
            metrics(self.models[1]),
            raw.replace(b'engine="0"', b'engine="1"'),
        ):
            with self.assertRaises(ValueError):
                pd.counters(bad, model)

    def test_no_transfer_recomputation_and_concurrent_activity_fail(self):
        initial = dict.fromkeys(pd.METRICS, 0)
        before = [initial, initial]
        prefill = {**initial, pd.REQUESTS: 1}
        decode = {**prefill, pd.EXTERNAL: 128, pd.BYTES: 1024, pd.TRANSFERS: 1}
        for metric, value in (
            (pd.REQUESTS, 2),
            (pd.REQUESTS, 0),
            (pd.EXTERNAL, 0),
            (pd.EXTERNAL, 129),
            (pd.BYTES, 0),
            (pd.TRANSFERS, 0),
            *((k, 1) for k in pd.ERRORS),
        ):
            with self.subTest(metric=metric), self.assertRaises(ValueError):
                pd.verify(before, [prefill, {**decode, metric: value}])
        with self.assertRaisesRegex(ValueError, "reset"):
            pd.verify([initial, {**initial, pd.BYTES: 2048}], [prefill, decode])
