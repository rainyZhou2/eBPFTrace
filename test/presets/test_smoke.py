import io
import json
import socket
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import patch

from scripts.presets.catalog import PROFILES, inventory, render
from scripts.presets.checks import Failure, check_clock, check_socket, render_result
from scripts.presets.report import select_target, validate_report
from scripts.presets.smoke import smoke


class Smoke(unittest.TestCase):
    def test_auth_failure_blocks_submission_and_default_smoke_is_read_only(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "deployment"
            render(inventory("cpu", "team", "trial", ["node=17"], ""), root)
            with patch("scripts.presets.smoke.check_auth", return_value=None) as auth, \
                    patch("scripts.presets.smoke.diagnose") as submit:
                with redirect_stdout(io.StringIO()):
                    self.assertTrue(smoke(root, "report", None, False, None))
                    auth.side_effect = Failure("Query authentication failed")
                    self.assertFalse(smoke(root, "report", None, True, None))
                submit.assert_not_called()

    def test_missing_btf_is_visible_in_terminal_and_html(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "deployment"
            render(inventory("doctor", None, None, [], ""), root)
            output = root / "preflight.html"
            stream = io.StringIO()
            with patch("scripts.presets.smoke.os.access", side_effect=lambda path, _: "btf" not in path), \
                    patch("scripts.presets.smoke.doctor_probe", return_value=None), redirect_stdout(stream):
                self.assertFalse(smoke(root, "doctor", None, False, output))
            self.assertIn("/sys/kernel/btf/vmlinux", output.read_text())
            self.assertIn("/sys/kernel/btf/vmlinux", stream.getvalue())

    def test_peer_contract_requires_private_socket_owner_and_all_tags(self):
        with tempfile.TemporaryDirectory(dir="/tmp") as directory:
            path = Path(directory) / "facts"
            meta = Path(str(path) + ".capabilities")
            with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as peer:
                peer.bind(str(path))
                path.chmod(0o620)
                data = dict(contract_revision=1, payload_tags=[33, 35, 37], stream_receipts=1)
                meta.write_text(json.dumps(data))
                meta.chmod(0o440)
                check_socket(path, PROFILES["inference"])
                for change in (dict(contract_revision=2), dict(payload_tags=[35]), dict(stream_receipts=0),
                               dict(payload_tags=[35, "37"])):
                    meta.chmod(0o600)
                    meta.write_text(json.dumps(dict(data, **change)))
                    with self.assertRaises(Failure):
                        check_socket(path, PROFILES["inference"])
                meta.unlink()
                meta.symlink_to(path)
                with self.assertRaises((Failure, OSError)):
                    check_socket(path, PROFILES["inference"])

    def test_unknown_clocks_and_missing_series_are_not_healthy(self):
        check_clock("etrace_agent_clock_synced 1.0\n")
        for text in ("", "etrace_agent_clock_synced 0", "etrace_agent_clock_synced -1", "other 1"):
            with self.assertRaises(Failure):
                check_clock(text)

    def test_html_report_escapes_evidence(self):
        text = render_result([{"check": "gpu", "status": "FAIL", "detail": "<script>bad</script>"}])
        self.assertIn("FAIL", text)
        self.assertNotIn("<script>bad", text)

    def test_report_requires_matching_job_target_revision_and_explanation(self):
        event = {"source_instance": "gpu", "sequence": "12"}
        item = dict(host="h", provider="etrace-pytorch", event=event, time_ns="100", kind="observation")
        plan = dict(profile="sdk-only", job="job", nodes={"h": 10})
        self.assertEqual(select_target(plan, [item]), item)
        for change in (dict(host="other"), dict(provider="etrace-linux"), dict(event={})):
            with self.assertRaises(Failure):
                select_target(plan, [dict(item, **change)])
        plan.update(profile="nccl", nodes={"a": 1, "b": 2})
        rank = dict(item, host="a", provider="etrace-nccl", group="g", collective_sequence="1",
                    kind="collective", membership_epoch="2", sequence_namespace="torch_pg", operation="reduce", rank=0)
        peer = dict(rank, host="b", rank=1)
        select_target(plan, [rank, peer])
        for change in (dict(group="x"), dict(rank=0), dict(rank=None), dict(membership_epoch="3"),
                       dict(sequence_namespace="nccl"), dict(operation="broadcast"), dict(collective_sequence="9")):
            with self.assertRaises(Failure):
                select_target(plan, [rank, dict(peer, **change)])
        report = dict(job_id="job", target=event, status="PARTIAL", graph_revision="1",
                      evidence_health=dict(state="INCOMPLETE", summary="Missing dependency"))
        validate_report(report, "job", event)
        for change in (dict(job_id="other"), dict(status="FAILED"), dict(target={}),
                       dict(graph_revision="0"), dict(evidence_health={}),
                       dict(evidence_health={"state": "TARGET_MISSING", "summary": "No target"})):
            with self.assertRaises(Failure):
                validate_report(dict(report, **change), "job", event)
