# SPDX-License-Identifier: Apache-2.0
"""After sealing outputs, compare independent events within preregistered strata."""

import argparse
from collections import Counter, defaultdict
from pathlib import Path
import re
import statistics
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from assurance import cli, digest, encoded, parse, publish, read, require, rows, save, sha
from compare.blind_score import score
from score import bootstrap, rate


def assess(root, seal, reference, output):
    registration = read(root / "registration.json", 64 << 20)
    reg = parse(registration)
    require(sha(seal["registration"]) == digest(registration), "registration drift")
    attempts = {r["attempt_id"]: r for r in reg["attempts"]}
    require(
        len(attempts) == len(reg["attempts"]) and set(seal["results"]) == set(attempts),
        "incomplete registration",
    )
    captured = {}
    remaining_bytes = 256 << 20
    for key, row in attempts.items():
        require(re.fullmatch("[a-f0-9]{32}", key), "invalid attempt id")
        checksum = seal["results"][key]
        if checksum is None:
            continue
        raw = read(root / (key + ".json"), 8 << 20)
        remaining_bytes -= len(raw)
        require(remaining_bytes >= 0, "result archive budget exceeded")
        require(digest(raw) == sha(checksum), "changed output")
        result = parse(raw)
        require(
            result["catalog_digest"] == reg["catalog_digest"]
            and all(
                result[k] == row[k] for k in ("trial_id", "attempt_id", "tool_id", "config_digest", "ablation")
            ),
            "foreign result",
        )
        require(
            result["status"] in ("SEALED", "MISSING", "FAIL", "NOT_APPLICABLE"), "unrecognized trial status"
        )
        captured[key] = result
    truth = {}
    for record in rows(reference, expected_digest=sha(seal["reference"])):
        key = record["attempt_id"]
        require(
            key in attempts
            and key not in truth
            and record["source"] == "independent_observer"
            and record["trial_id"] == attempts[key]["trial_id"],
            "unregistered reference",
        )
        truth[key] = record
    counts = defaultdict(Counter)
    differences, trials, pairs = [], [], defaultdict(dict)
    for key, row in attempts.items():
        result = captured.get(key, {})
        state = result.get("status", "MISSING")
        name = row["tool_id"] + ("/" + row["ablation"] if row["ablation"] else "")
        if state == "SEALED" and row["tool_id"] != "no_capture":
            if key not in truth:
                state = "MISSING"
            else:
                values = score(truth[key]["events"], result["output"]["events"], truth[key]["window"])
                differences.append(dict(attempt_id=key, **values))
                state = "METHOD_ONLY" if result["support"] == "METHOD_ONLY" else "EVALUATED"
                if state == "EVALUATED" and values["f1"] is not None:
                    pairs[row["pair_id"]][name] = values["f1"]
        counts[name][state] += 1
        trials.append(dict(**row, status=state))
    metrics = {}
    for name in counts:
        if name in ("no_capture", "etrace_pinned"):
            continue
        matched = {
            key: item[name] - item["etrace_pinned"]
            for key, item in pairs.items()
            if name in item and "etrace_pinned" in item
        }
        values = list(matched.values())
        metrics[name] = dict(
            pairs=matched,
            mean_f1_delta=statistics.fmean(values) if values else None,
            ci95=bootstrap(values, reg["spec"]["seed"]) if len(values) >= 30 else None,
        )
    output.mkdir(mode=0o700)
    publish(output / "trials.jsonl", b"".join(map(encoded, trials)))
    publish(output / "claim_diffs.jsonl", b"".join(map(encoded, differences)))
    save(output / "paired_metrics.json", metrics)
    save(output / "coverage.json", counts)
    markdown = [
        "# Paired comparison",
        "",
        "These observations cannot authorize release.",
        "",
        "| Arm | Registered | Measured | Missing | Failed | Method only | Inapplicable |",
        "|---|---:|---:|---:|---:|---:|---:|",
    ]
    for name, count in sorted(counts.items()):
        measured = count["EVALUATED"] + count["SEALED"]
        markdown.append(
            f"| {name} | {sum(count.values())} | {measured} | {count['MISSING']} | {count['FAIL']} | {count['METHOD_ONLY']} | {count['NOT_APPLICABLE']} |"
        )
    publish(output / "report.md", ("\n".join(markdown) + "\n").encode())
    total = sum(counts.values(), Counter())
    return dict(
        status="FAIL" if total["FAIL"] else "MISSING" if total["MISSING"] else "EVALUATED",
        measured=rate(total["EVALUATED"], len(attempts)),
        release_eligible=False,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("directory", "seal", "reference", "output"):
        parser.add_argument(name, type=Path)
    args = parser.parse_args()
    return assess(args.directory, parse(read(args.seal)), args.reference, args.output)


if __name__ == "__main__":
    raise SystemExit(cli(main))
