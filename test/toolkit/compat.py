"""Exercise the public commands in a disposable directory."""

import argparse
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import tempfile

from semantic_diff import compare


def replay_difference(before, after, version, digest):
    # Only this pinned input predates solver budget accounting. Keep all other fields exact.
    admitted = {}
    if version == "1ad117f" and digest == "fc109f98f5823be3791fdfc1e7172e811e3fdd0053cfc109f67417b4fa057031":
        for name, value in (("candidate_scans", "0"), ("witness_bytes", "34")):
            if name not in before:
                admitted[name] = value
    return compare(before | admitted, after), admitted


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("binary", type=Path)
    parser.add_argument("--baseline", type=Path)
    parser.add_argument("--baseline-version")
    args = parser.parse_args()
    if args.baseline_version and not args.baseline:
        parser.error("--baseline-version requires --baseline")
    binary = args.binary.resolve()
    golden = Path(__file__).resolve().parent / "golden" / "wait.etrace"

    def run(*cmd, code=0, exe=binary):
        proc = subprocess.run([exe, *cmd], capture_output=True, timeout=20)
        if proc.returncode != code:
            raise RuntimeError(f"{cmd}: {proc.returncode} {proc.stderr[:512]!r}")
        return proc.stdout

    assert compare({"edges": [1, 2, 1]}, {"edges": [2, 1, 1]}) is None
    assert compare({"edges": [1, 2, 1]}, {"edges": [2, 1]})
    assert compare({"metric": None}, {"metric": 0})
    assert compare({"nodes": [1, 2]}, {"nodes": [2, 1]})
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        f = root / golden.name
        shutil.copyfile(golden, f)
        info = json.loads(run("inspect", "--input", f, "--verify"))
        assert info["verified"] and not info["provenance_verified"]
        report = json.loads(run("analyze", "--input", f))
        with f.open("rb") as stream:
            fd = stream.fileno()
            for size, code in ((f.stat().st_size, 0), (f.stat().st_size - 1, 4)):
                req = [binary, "analyze", "--input-fd", str(fd), "--max-input-bytes", str(size)]
                response = subprocess.run(req, pass_fds=[fd], capture_output=True, timeout=10)
                assert response.returncode == code, response.stderr
                if code == 0:
                    assert json.loads(response.stdout) == report
        run("analyze", "--input", f, "--input-fd", "3", code=2)
        assert report["observations"][0]["duration_ns"] == "84000000"
        assert report["metrics"]["peer_gpu_impact_ns"] is None
        assert report["explanations"][0]["decision"] == "interval_only"
        assert report["explanations"][0]["claim_id"] in {c["claim_id"] for c in report["claims"]}
        hops = report["observations"][0]["original_wait"]["hops"]
        assert [hop["grade"] for hop in hops] == ["OBSERVED", "INFERRED"]
        run("analyze", "--input", f, "--require-complete", code=5)
        run("analyze", "--input", f, "--window", "1", code=2)
        target = root / "target.json"
        target.write_text(json.dumps(report["target"]))
        run("analyze", "--input", f, "--target", target, code=2)
        derived = json.loads(run("analyze", "--input", f, "--derive", "--target", target))
        # The sealed fixture pins graph-v4. A fresh derivation fingerprints the current policy.
        assert derived["derived"] and not report["derived"]
        assert report["algorithm"] == "graph-v4" and derived["algorithm"] == "graph-v5"
        assert derived["rules"] == report["rules"]
        assert derived["input_digest"] != report["input_digest"]
        assert derived["policy_digest"] != report["policy_digest"]
        target.write_text("{}")
        run("analyze", "--input", f, "--derive", "--target", target, code=2)
        regression = root / "regression.etrace"
        run("export", "--input", f, "--format", "regression-archive", "--out", regression)
        bundle = json.loads(run("inspect", "--input", regression, "--verify"))
        assert bundle["frames"]["EXPLANATION_INDEX"] == bundle["frames"]["REPLAY_RECEIPT"] == "1"
        cached = root / "cached.json"
        run("export", "--input", f, "--format", "saved-diagnosis-json", "--out", cached, code=3)
        run("export", "--input", regression, "--format", "saved-diagnosis-json", "--out", cached)
        snapshot = json.loads(cached.read_bytes())
        assert not snapshot["provenance_verified"]
        assert compare(snapshot["diagnosis"], report["windows"][0]["diagnosis"]) is None
        assert json.loads(run("analyze", "--input", regression))["windows"] == report["windows"]
        minimum = root / "minimum.etrace"
        minimized = json.loads(run("export", "--input", f, "--format", "minimized-archive", "--out", minimum))
        assert minimized["derivation"]["parent_archive_id"] == info["archive_id"]
        assert minimized["derivation"]["removed_events"] == 0
        diff = json.loads(run("compare", "--before", f, "--after", minimum, "--rule-diff"))
        assert diff["same_evidence_and_budget"] and not diff["branch_switch"]
        assert not diff["added_edges"] and not diff["removed_edges"] and not diff["downgraded_edges"]
        reruled = root / "reruled.etrace"
        rule_args = ["export", "--input", f, "--format", "reruled-archive", "--out", reruled]
        run(*rule_args, "--rules", report["rules"], code=2)
        run(*rule_args, "--rules", "unknown", "--reason", "validation", code=3)
        assert not reruled.exists()
        changed = json.loads(run(*rule_args, "--rules", report["rules"], "--reason", "validation"))
        assert changed["derivation"]["parent_window_digest"] == report["window_digest"]
        current = json.loads(run("analyze", "--input", reruled))
        assert current["policy_digest"] == derived["policy_digest"]
        assert current["input_digest"] == derived["input_digest"]
        target.write_text(json.dumps(report["target"]))
        invalid = root / "invalid.etrace"
        run("export", "--input", f, "--format", "negative-archive", "--remove-evidence", target,
            "--out", invalid, code=2)
        assert not invalid.exists()
        window = root / "window.pb"
        run("export", "--input", f, "--window", "0", "--format", "window-pb", "--out", window)
        raw = run("causality-replay", "--input", window)
        assert compare(json.loads(raw), report["windows"][0]["diagnosis"]) is None
        if args.baseline:
            old = args.baseline.resolve()
            version = run("version", exe=old).decode().strip()
            if args.baseline_version and version != args.baseline_version:
                raise RuntimeError(f"expected baseline {args.baseline_version}, got {version}")
            baseline = run("causality-replay", "--input", window, exe=old)
            digest = hashlib.sha256(window.read_bytes()).hexdigest()
            diff, admitted = replay_difference(json.loads(baseline), json.loads(raw), version, digest)
            print(json.dumps(dict(input=digest, baseline=version, candidate=run("version").decode().strip(),
                                  operation="causality-replay", admitted=admitted, difference=diff)))
            if diff:
                raise RuntimeError(f"unapproved replay difference at {diff[0]}")
        assert not window.stat().st_mode & 0o077
        html = root / "report.html"
        run("report", "--input", f, "--out", html)
        first = html.read_bytes()
        assert b"84000000" in first and b"<script" not in first
        run("report", "--input", f, "--out", html, code=1)
        assert html.read_bytes() == first
        reduced = root / "private.etrace"
        run("export", "--input", f, "--out", reduced, "--format", "redacted-archive")
        assert b"node-a" not in reduced.read_bytes()
        assert json.loads(run("analyze", "--input", reduced, "--derive"))["status"] == "PARTIAL"
        before = json.loads(run("compare", "--before", f, "--after", f))
        assert before["gain_ns"] is None
        assert "same_archive" in before["missing_evidence"]
        assert before["dimensions"]["driver"] == "unknown"
        assert before["dimensions"]["metric_semantics_version"] == "equal"
        manifest = root / "inventory.json"
        inv = dict(schema="etrace.run/v1", tenant="lab", job_id="train-42.1",
                   run_id="synthetic-run", group_uuid="world", membership_epoch="3",
                   expected_ranks=[0, 1], inputs=[dict(host_id="node-a", file=f.name, rank=0)])
        manifest.write_text(json.dumps(inv))
        merged = root / "merged.etrace"
        receipt = json.loads(run("merge", "--manifest", manifest, "--out", merged))
        assert receipt["provenance"]["missing_ranks"] == [1]
        assert json.loads(run("analyze", "--input", merged))["status"] == "PARTIAL"
        manifest.write_text('{"tenant":"other",' + json.dumps(inv)[1:])
        run("merge", "--manifest", manifest, "--out", root/"duplicate.etrace", code=2)
        inv["inputs"][0]["file"] = "../wait.etrace"
        manifest.write_text(json.dumps(inv))
        run("merge", "--manifest", manifest, "--out", root/"unsafe.etrace", code=2)
        inv["inputs"][0]["file"] = "link.etrace"
        (root / "link.etrace").symlink_to(f)
        manifest.write_text(json.dumps(inv))
        run("merge", "--manifest", manifest, "--out", root/"link-out.etrace", code=2)
    print("offline replay, compatibility, missing evidence and merge checks passed")


if __name__ == "__main__":
    main()
