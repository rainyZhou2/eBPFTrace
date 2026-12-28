# SPDX-License-Identifier: Apache-2.0
"""Loopback integration of the HTTPS client boundaries. No public endpoints or shared trust roots."""

from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import os
from pathlib import Path
import secrets
import shutil
import ssl
import subprocess
import sys
import tempfile
import threading
import time
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "benchmark/diagnosis"))
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "sdk/storage"))
import engine_trial
import inventory_watch
import reference_observer


@unittest.skipUnless(os.environ.get("ETRACE_TEST_HTTPS") == "1" and shutil.which("openssl"),
                     "requires a private loopback socket and OpenSSL")
class AdapterTLS(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        cert, key = str(root / "cert.pem"), str(root / "key.pem")
        subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", key,
                        "-out", cert, "-subj", "/CN=localhost", "-addext", "subjectAltName=IP:127.0.0.1",
                        "-days", "1"], capture_output=True, timeout=15, check=True)
        bearer = secrets.token_hex(32)
        token = root / "token"
        token.write_text(bearer)
        logs = []
        self.logs = logs

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_):
                return

            def do_GET(self):
                logs.append((self.path, self.headers.get("Authorization") == "Bearer " + bearer))
                status = 410 if self.path.startswith("/expired") else 302 if self.path.startswith("/redirect") else 200
                self.send_response(status)
                self.end_headers()
                if status == 200:
                    self.wfile.write(b'{"type":"BOOKMARK","revision":"v2"}\n')

            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.end_headers()
                count = 0 if body["model"] == "short" else body["max_tokens"]
                for row in (dict(choices=[dict(index=0, text="output")]),
                            dict(choices=[], usage=dict(prompt_tokens=len(body["prompt"]), completion_tokens=count))):
                    self.wfile.write(b"data: " + json.dumps(row).encode() + b"\n\n")
                self.wfile.write(b"data: [DONE]\n\n")

        server = HTTPServer(("127.0.0.1", 0), Handler)
        self.addCleanup(server.server_close)
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(cert, key)
        server.socket = context.wrap_socket(server.socket, server_side=True)
        worker = threading.Thread(target=server.serve_forever, kwargs=dict(poll_interval=.01))
        worker.start()
        self.addCleanup(worker.join, 2)
        self.addCleanup(server.shutdown)
        self.config = dict(origin="https://127.0.0.1:" + str(server.server_port), ca=cert, cert=cert, key=key,
                           token_file=str(token), model="fixed")

    def test_auth_scope_no_redirects_and_streaming_responses(self):
        api = inventory_watch.Endpoint(self.config["origin"], self.config["token_file"], self.config["ca"])
        api.deadline = time.monotonic() + 10
        self.assertEqual(api.get("/inventory", cursor="1/&")["revision"], "v2")
        self.assertEqual(list(api.watch("/events", revision="v1"))[0]["type"], "BOOKMARK")
        with self.assertRaises(inventory_watch.Expired):
            api.get("/expired")
        with self.assertRaises(ValueError):
            api.get("/redirect")
        response = reference_observer._get(self.config, dict(diagnosis_id="id", graph_revision="3"))
        self.assertEqual(response["revision"], "v2")
        self.assertEqual(self.logs[-1], ("/api/v1/diagnoses/id?revision=3", True))
        self.assertIn("cursor=1%2F%26", self.logs[0][0])
        self.assertTrue(all(authorized for _, authorized in self.logs))
        row = engine_trial._send(self.config, [22, 33], "a" * 32, 8)
        self.assertEqual((row["tokens"], row["input_tokens"]), (8, 2))
        with self.assertRaises(ValueError):
            engine_trial._send(dict(self.config, model="short"), [22, 33], "b" * 32, 8)
