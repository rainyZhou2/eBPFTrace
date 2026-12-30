"""Compare multi-rank CLI output with windows built directly from source events."""

import argparse
import base64
import hashlib
import json
import os
from pathlib import Path
import socket
import subprocess
import tempfile
import time
import unittest


def command(*args, code=0):
    result = subprocess.run(args, capture_output=True, timeout=20, check=False)
    if result.returncode != code:
        raise AssertionError(f"{args} returned {result.returncode}, expected {code}, stderr={result.stderr[:512]!r}")
    return result.stdout


def inventory():
    members = []
    for rank in range(4):
        host = "node-a" if rank < 2 else "node-b"
        members.append(dict(host_id=host, rank=rank, file=f"rank-{rank}.etrace",
                            device=f"GPU-{rank}", generation="3", boot_id=f"boot-{host}",
                            process_generation=str(100 + rank)))
    return dict(schema="etrace.run/v1", tenant="lab", job_id="train-42.1", run_id="ddp-run-0081",
                group_uuid="dp-group-a", membership_epoch="7", expected_ranks=list(range(4)), inputs=members)


class MergeTests(unittest.TestCase):
    def prepare(self, mode="normal", manifest=None):
        tmp = tempfile.TemporaryDirectory(prefix="merge-")
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.run_file = self.root / "run.json"
        self.out = self.root / "combined.etrace"
        self.spec = manifest or inventory()
        self.run_file.write_text(json.dumps(self.spec))
        if mode:
            command(self.fixture, self.run_file, mode)

    def merge(self, code=0, extra=(), input_ledgers=0):
        options = ("--require-complete",) if code == 5 else ()
        raw = command(self.cli, "merge", "--manifest", self.run_file, "--out", self.out, *options, *extra, code=code)
        self.assertFalse(self.out.with_suffix(".etrace.partial").exists())
        if code not in (0, 5):
            self.assertFalse(self.out.exists())
            return None
        result = json.loads(raw)
        self.assertEqual(result["schema"], "etrace.merge/v1")
        self.assertEqual(result["status"], "PARTIAL")
        self.assertIn("external_authority_required", result["provenance"]["gaps"])
        self.assertIn("unverified_common_watermark", result["provenance"]["gaps"])
        self.assertGreater(int(result["provenance"]["cutoff_ns"]), 0)
        self.assertFalse(self.out.stat().st_mode & 0o077)
        info = json.loads(command(self.cli, "inspect", "--input", self.out, "--verify"))
        self.assertEqual(info["archive_id"], result["archive_id"])
        self.assertFalse(info["provenance_verified"])
        self.assertEqual(info["metadata"]["scope"], "derived")
        self.assertEqual(info["metadata"]["parent_digests"], result["provenance"]["parent_digests"])
        self.assertEqual(info["frames"]["RUN_INVENTORY"], "1")
        self.assertEqual(info["frames"]["MERGE_PROVENANCE"], "1")
        self.assertEqual(info["frames"]["COVERAGE_LEDGER"], str(1 + input_ledgers))
        return result

    def analyze(self):
        report = json.loads(command(self.cli, "analyze", "--input", self.out))
        self.assertFalse(report["provenance_verified"])
        self.assertEqual(report["status"], "PARTIAL")
        self.assertIsNone(report["metrics"]["peer_gpu_impact_ns"])
        self.assertIsNone(report["metrics"]["recoverable_idle_ns"])
        return report

    def check_windows(self):
        report = self.analyze()
        self.assertEqual(len(report["windows"]), 3)
        self.assertEqual(report["profile"]["closed_waits"], "4")
        self.assertEqual(report["profile"]["observed_wait_sum_ns"], "276000000")
        for i, row in enumerate(report["windows"]):
            self.assertEqual(row["target"]["source_instance"], f"rank-{i}")
            wait = row["observations"][0]
            self.assertEqual(wait["duration_ns"], str((84 - 10 * i) * 1000000))
            self.assertEqual(wait["original_wait"]["duration_ns"], wait["duration_ns"])
            self.assertEqual(wait["start"]["normalized_ns"], "100000005000")
            file = self.root / f"window-{i}.pb"
            command(self.cli, "export", "--input", self.out, "--window", str(i),
                    "--format", "window-pb", "--out", file)
            self.assertEqual(file.read_bytes(), (self.root / f"reference-{i}.pb").read_bytes())
        return report["windows"]

    def test_reordered_four_ranks_match_direct_windows(self):
        self.prepare()
        merged = self.merge(code=5)
        self.assertEqual(merged["members"], 4)
        self.assertEqual(merged["provenance"]["missing_ranks"], [])
        self.assertNotIn("isolated_clock_domains", merged["provenance"]["gaps"])
        original = self.check_windows()
        reverse = inventory()
        reverse["inputs"].reverse()
        reverse["expected_ranks"].reverse()
        self.prepare(manifest=reverse)
        self.merge()
        self.assertEqual(original, self.check_windows())

    def test_host_arrivals_recover_only_after_a_pinned_late_rank(self):
        spec = inventory()
        spec["inputs"].reverse()
        self.prepare("arrivals", spec)
        late = self.root / "rank-3.etrace"
        held = late.rename(self.root / "held.etrace")
        initial = self.merge(code=5)
        self.assertEqual(initial["provenance"]["missing_ranks"], [3])
        self.assertEqual(len(initial["host_arrivals"]), 3)
        for row in initial["host_arrivals"]:
            self.assertEqual(row["status"], "incomplete")
            self.assertNotIn("latest_rank", row)
        prior = self.out
        digest = hashlib.sha256(prior.read_bytes()).digest()
        held.rename(late)
        self.out = self.root / "recovered.etrace"
        args = ("--previous", prior, "--previous-id")
        self.merge(code=2, extra=(*args, "0" * 64))
        amended = self.merge(extra=(*args, initial["archive_id"]))
        self.assertEqual(amended["provenance"]["revised_ranks"], [3])
        self.assertEqual(hashlib.sha256(prior.read_bytes()).digest(), digest)
        first, last, tie = amended["host_arrivals"]
        self.assertEqual([row["sequence"] for row in (first, last, tie)], [1, 2, 3])
        for row, rank in ((first, 0), (last, 3)):
            self.assertEqual(row["status"], "unique")
            self.assertEqual(row["latest_rank"], rank)
            self.assertEqual(row["minimum_lead_ns"], 980)
        self.assertEqual(tie["status"], "ambiguous")
        self.assertEqual(tie["candidates"], [1, 3])
        self.assertNotIn("latest_rank", tie)
        self.analyze()

    def test_reader_device_policy_binds_exact_archive_without_promoting_partial_capture(self):
        self.prepare()
        merged = self.merge()
        target = self.root / "target.json"
        target.write_text(json.dumps(self.analyze()["target"]))
        policy = self.root / "devices.json"
        source = dict(host="node-a", device="GPU-0", generation="3", epoch="1",
                      source="activities", attestor="proof", contexts=[7])
        body = dict(schema="etrace.device-policy/v1", tenant=self.spec["tenant"],
                    job_id=self.spec["job_id"], archive_id=merged["archive_id"], sources=[source])
        args = [self.cli, "analyze", "--input", self.out, "--device-policy", policy]
        mode = ["--derive", "--target", target]

        def pin(document):
            policy.write_text(json.dumps(document))
            return ["--device-policy-sha256", hashlib.sha256(policy.read_bytes()).hexdigest()]

        valid = pin(body)
        command(*args, *mode, code=2)
        command(*args, *valid, code=2)
        result = json.loads(command(*args, *mode, *valid))
        self.assertEqual(result["device_policy_sha256"], valid[1])
        self.assertEqual(result["status"], "PARTIAL")
        self.assertFalse(result["provenance_verified"])
        self.assertIsNone(result["metrics"]["peer_gpu_impact_ns"])
        policy.write_bytes(policy.read_bytes() + b" ")
        command(*args, *mode, *valid, code=2)
        for override in (dict(tenant="other"), dict(job_id="other"), dict(archive_id="0"*64),
                         dict(sources=[source, source]), dict(sources=[]), dict(extra=True),
                         dict(sources=[dict(source, generation="01")]),
                         dict(sources=[dict(source, contexts=[7, 7])]),
                         dict(sources=[dict(source, contexts=[])]),
                         dict(sources=[dict(source, contexts=[2**32])])):
            with self.subTest(override=override):
                command(*args, *mode, *pin(dict(body, **override)), code=2)

    def test_exact_retry_is_deduplicated(self):
        for mode in ("duplicate", "profile-duplicate"):
            with self.subTest(mode=mode):
                self.prepare(mode)
                self.assertEqual(self.merge()["provenance"]["duplicates"], "1")
                self.check_windows()

    def test_missing_rank_preserves_expected_set(self):
        spec = inventory()
        spec["inputs"].pop()
        self.prepare(manifest=spec)
        (self.root / "rank-2.etrace").unlink()
        merged = self.merge()
        self.assertEqual(merged["members"], 2)
        self.assertEqual(merged["provenance"]["missing_ranks"], [2, 3])
        self.assertEqual(len(merged["provenance"]["parent_digests"]), 2)
        self.assertIn("missing_ranks", self.analyze()["missing_evidence"])

    def test_late_rank_produces_a_pinned_immutable_revision(self):
        self.prepare()
        late = self.root / "rank-3.etrace"
        held = late.rename(self.root / "held.etrace")
        initial = self.merge()
        self.assertEqual(initial["provenance"]["revision"], "1")
        previous = self.out
        digest = hashlib.sha256(previous.read_bytes()).hexdigest()
        base = ("--previous", previous, "--previous-id", initial["archive_id"])
        self.out = self.root / "revision-2.etrace"
        self.merge(code=2, extra=base)
        held.rename(late)
        self.merge(code=2, extra=base[:2])
        self.merge(code=2, extra=(*base[:3], "0" * 64))
        amended = self.merge(extra=base)
        revision = amended["provenance"]
        self.assertEqual(revision["previous_archive_id"], initial["archive_id"])
        self.assertEqual(revision["parent_digests"][-1], initial["archive_id"])
        self.assertEqual(revision["revision"], "2")
        self.assertEqual(revision["revised_ranks"], [3])
        self.assertEqual(revision["missing_ranks"], [])
        self.assertEqual(self.analyze()["merge"], revision)
        self.assertEqual(hashlib.sha256(previous.read_bytes()).hexdigest(), digest)
        self.assertEqual(json.loads(command(self.cli, "analyze", "--input", previous))["merge"], initial["provenance"])
        base = ("--previous", self.out, "--previous-id", amended["archive_id"])
        self.out = self.root / "revision-3.etrace"
        late.rename(held)
        self.merge(code=2, extra=base)
        held.rename(late)
        third = self.merge(extra=(*base, *self.receipt_args(self.receipt())))
        self.assertEqual(third["provenance"]["revision"], "3")
        self.assertTrue(third["provenance"]["receipt_changed"])
        self.assertEqual(third["provenance"]["revised_ranks"], [])

    def test_revision_does_not_drop_receipts_or_go_back_in_time(self):
        self.prepare()
        receipt = self.receipt()
        initial = self.merge(extra=self.receipt_args(receipt))
        base = ("--previous", self.out, "--previous-id", initial["archive_id"])
        self.out = self.root / "revision-2.etrace"
        self.merge(code=2, extra=base)
        for diff in (dict(received_cutoff_ns="100950000000"), dict(observer="another")):
            self.merge(code=2, extra=(*base, *self.receipt_args(dict(receipt, **diff))))

    def test_replacement_requires_a_fresh_receipt_for_the_affected_rank(self):
        self.prepare()
        initial = self.merge(extra=self.receipt_args(self.receipt()))
        base = ("--previous", self.out, "--previous-id", initial["archive_id"])
        self.out = self.root / "revision-2.etrace"
        updated = self.root / "update"
        updated.mkdir()
        run = updated / "run.json"
        run.write_bytes(self.run_file.read_bytes())
        command(self.fixture, run, "duplicate")
        (updated / "rank-0.etrace").replace(self.root / "rank-0.etrace")
        self.merge(code=2, extra=(*base, *self.receipt_args(self.receipt())))
        missing = dict(self.receipt((1,)), received_cutoff_ns="102000000000")
        self.merge(code=2, extra=(*base, *self.receipt_args(missing)))
        current = dict(self.receipt(), received_cutoff_ns="102000000000")
        revised = self.merge(extra=(*base, *self.receipt_args(current)))["provenance"]
        self.assertEqual(revised["revised_ranks"], [0])
        self.assertTrue(revised["receipt_changed"])
        self.assertEqual(revised["duplicates"], "1")

    def test_clock_gaps_keep_local_observations(self):
        for mode, reason in [("no-clock", "missing_clock_evidence"), ("stale", "clock_evidence_stale"),
                             ("clock-changed", "clock_epoch_mismatch"), ("rollback", "clock_discontinuity"),
                             ("offset-jump", "clock_discontinuity"), ("wall-step", "clock_discontinuity"),
                             ("unsynced", "clock_unsynchronized"), ("cross-epoch", "clock_epoch_mismatch")]:
            with self.subTest(mode=mode):
                self.prepare(mode)
                merged = self.merge()
                self.assertIn(reason, merged["provenance"]["gaps"])
                self.assertIn("isolated_clock_domains", merged["provenance"]["gaps"])
                command(self.cli, "analyze", "--input", self.out, "--derive", code=3)
                report = self.analyze()
                self.assertEqual(report["profile"]["closed_waits"], "4")
                if mode != "cross-epoch":
                    self.assertEqual(report["observations"][0]["original_wait"]["duration_ns"], "84000000")
                    target = self.root / "target.json"
                    target.write_text(json.dumps(report["target"]))
                    local = json.loads(command(self.cli, "analyze", "--input", self.out, "--derive", "--target", target))
                    self.assertEqual(local["target"], report["target"])
                    self.assertIn("isolated_clock_domains", local["missing_evidence"])
                    self.assertNotIn("rank-2", json.dumps(local["windows"]))
                    self.assertNotIn("rank-3", json.dumps(local["windows"]))

    def receipt(self, ranks=(0, 1, 2, 3)):
        streams = []
        for rank in ranks:
            info = json.loads(command(self.cli, "inspect", "--input", self.root / f"rank-{rank}.etrace"))
            streams.append(dict(rank=rank, source_instance=f"rank-{rank}", provider="etrace.offcpu",
                                archive_id=info["archive_id"], session_id=f"session-{rank}",
                                epoch="1", first_seq="1", last_seq="1", persisted_seq="1", closed=True,
                                begin_ns="100000005000", end_ns=str(100100005000 - rank * 1000),
                                uncertainty_ns=str(10 + rank), gaps=[]))
        return dict(schema="etrace.coverage/v1", inventory_digest=hashlib.sha256(self.run_file.read_bytes()).hexdigest(),
                    received_cutoff_ns="101000000000", observer="lab-observer", streams=streams)

    def receipt_args(self, receipt):
        path = self.root / "receipt.json"
        path.write_text(json.dumps(receipt))
        return ("--coverage", path, "--coverage-sha256", hashlib.sha256(path.read_bytes()).hexdigest())

    def recorded_receipt(self, mode="record-ok"):
        spec = inventory()
        ticks = int(Path("/proc/self/stat").read_bytes().rsplit(b")", 1)[1].split()[19])
        member = spec["inputs"][0]
        member.update(host_id=socket.gethostname(), boot_id=Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
                      process_generation=str(ticks * 10**9 // os.sysconf("SC_CLK_TCK")), authorization_ref="grant-0")
        spec.update(inputs=[member], expected_ranks=[0])
        self.prepare(None, spec)
        start = time.time_ns() - 5000000
        def stamp(at):
            return dict(domain="unix", raw_ns=str(at), normalized_ns=str(at), uncertainty_ns="10",
                        calibration_epoch="1")
        event = dict(schema_version=1, host_id=member["host_id"], job_id=spec["job_id"], provider="etrace-cupti",
                     id=dict(source_instance="cuda-0", sequence="1"), stamp=stamp(start),
                     resources=[dict(kind="gpu", scope=member["host_id"],
                                     opaque_id=base64.b64encode(member["device"].encode()).decode(),
                                     generation=member["generation"])],
                     activity=dict(activity_kind="cuda_kernel", end=stamp(start + 500000)))
        path = self.root / "events.sock"
        with subprocess.Popen([self.fixture, self.run_file, mode], stderr=subprocess.PIPE) as child:
            for _ in range(300):
                if path.exists() or child.poll() is not None:
                    break
                time.sleep(0.01)
            if path.exists():
                with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as client:
                    client.settimeout(1)
                    client.sendto(json.dumps(event).encode(), str(path))
            _, errors = child.communicate(timeout=5)
            self.assertEqual(child.returncode, 0, errors[:512])
        receipt = self.receipt((0,))
        receipt.update(schema="etrace.coverage/v2", received_cutoff_ns=str(time.time_ns()))
        receipt["streams"][0].update(stream_id="facts", generation="1", received_seq="1",
                                     termination="natural_completion", provider="etrace-cupti",
                                     session_id="recorded-session", source_instance="cuda-0",
                                     begin_ns=str(start - 3000000), end_ns=str(start + 3000000))
        owner = {k: v for k, v in member.items() if k != "file"}
        owner.update(target_pid=os.getpid(), mode="exclusive", owner_begin_ns=str(start - 2000000),
                     owner_end_ns=str(start + 2000000))
        proof = {k: spec[k] for k in ("tenant", "job_id", "run_id", "group_uuid", "membership_epoch")}
        proof.update(membership_ref="scheduler/8", ownership_ref="allocator/7", members=[owner],
                     begin_ns=str(start - 1000000), end_ns=str(start + 1000000))
        receipt["authority"] = proof
        return receipt

    def test_recorded_binding_requires_independent_scoped_proof(self):
        receipt = self.recorded_receipt()
        gap = "device_process_binding_unverified"
        self.assertIn(gap, self.merge(input_ledgers=1)["provenance"]["gaps"])
        self.out = self.root / "scoped.etrace"
        result = json.loads(command(self.cli, "merge", "--manifest", self.run_file, "--out", self.out,
                                    *self.receipt_args(receipt)))
        self.assertTrue(result["authority_checked_at_merge"], result["provenance"])
        self.assertNotIn(gap, result["provenance"]["gaps"])
        self.assertIn("portable_reverification_required", self.analyze()["missing_evidence"])
        raw = json.loads(command(self.cli, "inspect", "--input", self.root / "rank-0.etrace", "--verify"))
        self.assertIn(gap, raw["metadata"]["gaps"])

    def test_receipt_cannot_mask_a_missing_device_witness_or_other_gaps(self):
        for mode in ("record-loss", "record-drop", "record-no-scope", "record-wrong-namespace",
                     "record-no-ledger", "record-expired", "record-outside-cut", "record-open"):
            with self.subTest(mode=mode):
                receipt = self.recorded_receipt(mode)
                authority = receipt["authority"]
                if mode == "record-expired":
                    authority["members"][0]["owner_end_ns"] = authority["begin_ns"]
                if mode == "record-outside-cut":
                    authority["begin_ns"] = str(int(authority["end_ns"]) - 1000)
                if mode == "record-open":
                    receipt["streams"][0]["closed"] = False
                result = self.merge(extra=self.receipt_args(receipt), input_ledgers=int(mode != "record-no-ledger"))
                self.assertFalse(result["authority_checked_at_merge"])
                self.assertIn("device_process_binding_unverified", result["provenance"]["gaps"])
                self.assertTrue(result["provenance"]["coverage"]["blockers"])

    def scoped_receipt(self, mode="normal"):
        spec = inventory()
        for member in spec["inputs"]:
            member["authorization_ref"] = f'grant-{member["rank"]}'
        self.prepare(mode=mode, manifest=spec)
        receipt = self.receipt()
        receipt["schema"] = "etrace.coverage/v2"
        for stream in receipt["streams"]:
            stream.update(stream_id="events", generation="1", received_seq="1", termination="natural_completion")
        identity = ("tenant", "job_id", "run_id", "group_uuid", "membership_epoch")
        proof = {field: spec[field] for field in identity}
        proof.update(membership_ref="job-controller/81", ownership_ref="allocator/34",
                     begin_ns="100001000000", end_ns="100090000000", members=[])
        for member in spec["inputs"]:
            entry = {k: v for k, v in member.items() if k != "file"}
            entry.update(target_pid=100 + 2 * member["rank"], mode="exclusive",
                         owner_begin_ns="99000000000", owner_end_ns="101000000000")
            proof["members"].append(entry)
        receipt["authority"] = proof
        return receipt

    def test_authority_applies_only_to_pinned_members_owners_and_contiguous_cut(self):
        receipt = self.scoped_receipt()
        args = self.receipt_args(receipt)
        result = json.loads(command(self.cli, "merge", "--manifest", self.run_file, "--out", self.out, *args))
        self.assertTrue(result["authority_checked_at_merge"])
        proof = result["provenance"]["coverage"]
        self.assertEqual(proof["authority"]["members"], 4)
        self.assertEqual(proof["matched_streams"], 4)
        self.assertEqual(proof["receipt_sha256"], args[-1])
        self.assertEqual(proof["blockers"], [])
        self.assertEqual(proof["authority"]["begin_ns"], "100001000000")
        self.assertEqual(proof["authority"]["end_ns"], "100090000000")
        self.assertNotIn("unverified_common_watermark", result["provenance"]["gaps"])
        self.assertNotIn("external_authority_required", result["provenance"]["gaps"])
        reopened = self.analyze()
        self.assertIn("portable_reverification_required", reopened["missing_evidence"])
        self.assertEqual(reopened["merge"]["coverage"], proof)
        prior = ("--previous", self.out, "--previous-id", result["archive_id"])
        self.out = self.root / "revised.etrace"
        self.merge(code=2, extra=(*prior, *self.receipt_args(self.receipt())))
        receipt["authority"]["ownership_ref"] = "allocator/another"
        self.merge(code=2, extra=(*prior, *self.receipt_args(receipt)))

    def test_authority_rejects_unpinned_or_conflicting_identity_and_generation(self):
        receipt = self.scoped_receipt()
        args = self.receipt_args(receipt)
        self.merge(code=2, extra=args[:2])
        self.merge(code=2, extra=(*args[:3], "0" * 64))
        for location, changes in [
            (receipt, [dict(observer="rank-0")]),
            (receipt["authority"], [dict(tenant="other"), dict(membership_epoch="8"), dict(run_id="other")]),
            (receipt["authority"]["members"][0], [
                dict(device="GPU-1"), dict(generation="4"), dict(boot_id="other"),
                dict(authorization_ref="other"), dict(process_generation="101"), dict(target_pid=102)]),
            (receipt["streams"][0], [dict(received_seq="0"), dict(generation="2"), dict(stream_id="other")]),
        ]:
            for change in changes:
                with self.subTest(change=change):
                    prior = location.copy()
                    location.update(change)
                    self.merge(code=2, extra=self.receipt_args(receipt))
                    location.update(prior)

    def test_holes_open_streams_incomplete_members_and_ownership_block_the_cut(self):
        for case, reason in [
            ("gap", "coverage_cut_not_contiguous"),
            ("uncertain-boundary", "coverage_cut_not_contiguous"),
            ("owner-expired", "coverage_ownership_incomplete"),
            ("outside-cut", "coverage_unobserved_device"),
            ("shared", "coverage_ownership_incomplete"),
            ("partial", "coverage_unconfirmed_termination"),
            ("missing-member", "coverage_member_incomplete"),
            ("missing-file", "coverage_missing_source"),
            ("unknown-stream", "coverage_undeclared_source"),
            ("missing-device", "coverage_unobserved_device"),
            ("uncertain-clock", "coverage_clock_bounds"),
        ]:
            with self.subTest(case=case):
                receipt = self.scoped_receipt({"missing-device": "no-device", "uncertain-clock": "no-clock",
                                               "unknown-stream": "heartbeat-backlog"}.get(case, "normal"))
                proof = receipt["authority"]
                if case == "gap":
                    receipt["streams"][0]["gaps"] = [["100020000000", "100030000000"]]
                if case == "uncertain-boundary":
                    proof["begin_ns"] = "100000005012"
                if case == "owner-expired":
                    proof["members"][0]["owner_end_ns"] = "100089999999"
                if case == "outside-cut":
                    proof["begin_ns"] = "100089000000"
                if case == "shared":
                    proof["members"][0]["mode"] = "shared"
                if case == "partial":
                    receipt["streams"][0]["termination"] = "interrupted"
                if case == "missing-member":
                    proof["members"].pop()
                if case == "missing-file":
                    (self.root / "rank-2.etrace").unlink()
                result = self.merge(extra=self.receipt_args(receipt))
                self.assertFalse(result["authority_checked_at_merge"])
                self.assertIn(reason, result["provenance"]["coverage"]["blockers"])
                self.assertEqual(result["provenance"]["coverage"]["intervals"], [])

    def test_coverage_intersection_conservatively_splits_holes(self):
        self.prepare()
        receipt = self.receipt()
        receipt["observer"] = "lab<observer>"
        receipt["streams"][0]["gaps"] = [["100020000000", "100030000000"]]
        receipt["streams"][1]["gaps"] = [["100030000000", "100050000000"]]
        args = self.receipt_args(receipt)
        result = self.merge(extra=args)["provenance"]["coverage"]
        self.assertEqual(result["intervals"], [
            dict(begin_ns="100000005013", end_ns="100019999990"),
            dict(begin_ns="100050000011", end_ns="100100001987")])
        self.assertEqual(result["receipt_sha256"], args[-1])
        self.assertEqual(result["matched_streams"], 4)
        self.assertEqual(result["scope"], "declared_streams_only")
        self.assertEqual(self.analyze()["merge"]["coverage"], result)
        html = self.root / "review.html"
        command(self.cli, "report", "--input", self.out, "--out", html)
        self.assertIn("Declared streams only", html.read_text())
        self.assertIn("lab&lt;observer&gt;", html.read_text())
        self.assertNotIn("lab<observer>", html.read_text())

    def test_receipt_cutoff_cannot_attest_later_facts(self):
        self.prepare()
        receipt = self.receipt((0,))
        receipt["received_cutoff_ns"] = str(2**63 - 1)
        self.merge(code=2, extra=self.receipt_args(receipt))
        receipt["received_cutoff_ns"] = "100060000000"
        coverage = self.merge(extra=self.receipt_args(receipt))["provenance"]["coverage"]
        self.assertIn("coverage_after_cutoff", coverage["blockers"])
        self.assertEqual(coverage["intervals"], [])

    def test_no_closed_coverage_for_incomplete_or_uncertain_sources(self):
        for mode, change, reason in [
            ("normal", dict(persisted_seq="0"), "coverage_open_stream"),
            ("normal", dict(closed=False), "coverage_open_stream"),
            ("sequence-gap", dict(last_seq="3", persisted_seq="3"), "coverage_sequence_mismatch"),
            ("normal", dict(uncertainty_ns="9"), "coverage_clock_bounds"),
            ("normal", dict(epoch="2"), "coverage_clock_bounds"),
            ("normal", dict(end_ns="132000005000"), "coverage_clock_bounds"),
            ("normal", dict(gaps=[["100000005000", "100100005000"]]), "coverage_empty_intersection"),
            ("profile-only", {}, "coverage_missing_source"),
        ]:
            with self.subTest(mode=mode, reason=reason):
                self.prepare(mode)
                receipt = self.receipt((0,))
                receipt["streams"][0].update(change)
                result = self.merge(extra=self.receipt_args(receipt))["provenance"]["coverage"]
                self.assertEqual(result["intervals"], [])
                self.assertIn(reason, result["blockers"])

    def test_receipt_pin_and_identity_are_mandatory(self):
        self.prepare()
        receipt = self.receipt((0,))
        args = self.receipt_args(receipt)
        self.merge(code=2, extra=args[:2])
        self.merge(code=2, extra=(*args[:3], "f" * 64))
        for change in (dict(session_id="other"), dict(provider="other"), dict(archive_id="0" * 64),
                       dict(rank=99), dict(first_seq="01"), dict(begin_ns="9223372036854775808"),
                       dict(closed=1), dict(gaps=[["5", "6"]]), dict(extra=1)):
            modified = dict(receipt, streams=[dict(receipt["streams"][0], **change)])
            self.merge(code=2, extra=self.receipt_args(modified))
        receipt["streams"] *= 2
        self.merge(code=2, extra=self.receipt_args(receipt))

    def test_redaction_never_unifies_clock_domains(self):
        self.prepare("no-clock")
        self.merge()
        redacted = self.root / "redacted.etrace"
        command(self.cli, "export", "--format", "redacted-archive", "--input", self.out, "--out", redacted)
        command(self.cli, "analyze", "--input", redacted, "--derive", code=3)

    def test_attestor_reports_loss_for_a_different_stream(self):
        for mode, blocker in [
            ("manifest-drop", "coverage_reported_loss"),
            ("manifest-sampled", "coverage_reported_loss"),
            ("manifest-short-read", "coverage_persistence_mismatch"),
            ("manifest-short-write", "coverage_persistence_mismatch"),
            ("heartbeat-drop", "coverage_reported_loss"),
            ("heartbeat-invalidated", "coverage_reported_loss"),
            ("heartbeat-overcount", "coverage_persistence_mismatch"),
        ]:
            with self.subTest(mode=mode):
                self.prepare(mode)
                coverage = self.merge(extra=self.receipt_args(self.receipt((0, 1))))["provenance"]["coverage"]
                self.assertIn(blocker, coverage["blockers"])
                self.assertEqual(coverage["matched_streams"], 1)
                self.assertEqual(coverage["intervals"], [])

    def test_inflight_heartbeat_counts_do_not_override_terminal_receipt(self):
        self.prepare("heartbeat-backlog")
        coverage = self.merge(extra=self.receipt_args(self.receipt((0,))))["provenance"]["coverage"]
        self.assertEqual(coverage["matched_streams"], 1)
        self.assertEqual(coverage["blockers"], [])
        self.assertEqual(len(coverage["intervals"]), 1)

    def test_in_range_events_require_a_timely_frame_in_the_declared_session(self):
        for mode, blocker in [
            ("foreign-frame-session", "coverage_frame_session_mismatch"),
            ("unknown-receive", "coverage_receive_time_unknown"),
            ("late-receive", "coverage_received_after_cutoff"),
        ]:
            with self.subTest(mode=mode):
                self.prepare(mode)
                coverage = self.merge(extra=self.receipt_args(self.receipt((0,))))["provenance"]["coverage"]
                self.assertEqual(coverage["blockers"], [blocker])
                self.assertEqual(coverage["matched_streams"], 0)
                self.assertEqual(coverage["intervals"], [])

    def test_receipt_cutoff_includes_receive_clock_offset_and_error_once(self):
        for adjustment in [5009, 5010]:
            with self.subTest(adjustment=adjustment):
                self.prepare()
                receipt = self.receipt((0,))
                receipt["received_cutoff_ns"] = str(100150000000 + adjustment)
                coverage = self.merge(extra=self.receipt_args(receipt))["provenance"]["coverage"]
                self.assertEqual(bool(coverage["intervals"]), adjustment == 5010)
                self.assertEqual("coverage_received_after_cutoff" in coverage["blockers"], adjustment < 5010)

    def test_resource_policy_and_fact_gaps(self):
        for mode, reason in [("no-device", "unverified_device_binding"), ("mixed", "mixed_capture_policy"),
                             ("profile-only", "missing_raw_facts"), ("sequence-gap", "source_sequence_gap")]:
            with self.subTest(mode=mode):
                self.prepare(mode)
                self.assertIn(reason, self.merge()["provenance"]["gaps"])
                self.analyze()
        spec = inventory()
        for key in ("device", "generation"):
            del spec["inputs"][0][key]
        self.prepare(manifest=spec)
        self.assertIn("missing_device_binding", self.merge()["provenance"]["gaps"])

    def test_identity_and_input_conflicts_are_atomic(self):
        for mode in ("conflict", "cross-owner", "wrong-run", "wrong-boot", "wrong-rank",
                     "profile-host", "clock-host", "generation", "group", "wire-conflict",
                     "profile-conflict", "bad-manifest"):
            with self.subTest(mode=mode):
                self.prepare(mode)
                before = (self.root / "rank-0.etrace").read_bytes()
                self.merge(code=2)
                self.assertEqual(before, (self.root / "rank-0.etrace").read_bytes())
        spec = inventory()
        spec["inputs"][1]["boot_id"] = "restarted-on-the-same-host"
        self.prepare(manifest=spec)
        self.merge(code=2)

    def test_malformed_inventory_and_symlinks(self):
        for patch in (dict(file="../escape"), dict(file="/tmp/foreign"), dict(file="a//b"),
                      dict(file="rank-1.etrace"), dict(generation="01"), dict(rank=1),
                      dict(archive_digest="unknown")):
            with self.subTest(patch=patch):
                self.prepare()
                self.spec["inputs"][0].update(patch)
                self.run_file.write_text(json.dumps(self.spec))
                command(self.fixture, self.run_file, "validate", code=1)
                self.merge(code=2)
        self.prepare()
        first = self.root / "rank-0.etrace"
        first.rename(self.root / "alternate")
        first.symlink_to(self.root / "alternate")
        self.merge(code=2)

    def test_disallowed_replay_modes_and_immutable_destination(self):
        self.prepare()
        for flag in ("--preceding", "--impact", "--partition-shadow", "--derive"):
            command(self.cli, "merge", "--manifest", self.run_file, "--out", self.out, flag, "1", code=2)
            self.assertFalse(self.out.exists())
        self.merge()
        first = self.out.read_bytes()
        command(self.cli, "merge", "--manifest", self.run_file, "--out", self.out, code=1)
        self.assertEqual(first, self.out.read_bytes())


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("etrace", type=Path)
    parser.add_argument("fixture", type=Path)
    args = parser.parse_args()
    MergeTests.cli = args.etrace.resolve()
    MergeTests.fixture = args.fixture.resolve()
    unittest.main(argv=["equivalence"], verbosity=2)
