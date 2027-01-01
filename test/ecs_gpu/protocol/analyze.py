# SPDX-License-Identifier: Apache-2.0
"""Audit serialized two-host NCCL Ring/Simple run without comparing remote clocks."""

import argparse
import base64
from collections import Counter
from functools import lru_cache
import hashlib
import json
import os
from pathlib import Path
import re
import struct

from control import geometry
from erdma import RingNetwork, placement
from evidence import archive, distribution, receipt_audit, require
from journal import ELEMENTS, check_sequence, probe_summary, uint
import ring


VARIANTS = ("vendor", "baseline", "measured")
ROUNDS = 6
OPERATIONS = 1 + 3 * ROUNDS
LATE_NS = 250_000_000
GPU = r"GPU-[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}"


class ConflictingMask(ValueError):
    """A positive channel declaration conflicts with the local ring journal."""


def unique(pairs):
    row = dict(pairs)
    require(len(row) == len(pairs), "duplicate JSON field")
    return row


def read_rows(data, count=20000, limit=65536):
    require(data and data.count(b"\n") <= count, "empty or excessive input")
    lines = data.splitlines()
    require(1 <= len(lines) <= count and all(0 < len(line) <= limit for line in lines), "invalid JSONL")
    return [json.loads(line, object_pairs_hook=unique) for line in lines]


def case_name(seq, nranks=2):
    if seq == 0:
        return "warmup"
    iteration, position = divmod(seq - 1, 3)
    return ("control", f"late{(iteration % 2) * (nranks - 1)}", "recovery")[position]


@lru_cache(maxsize=2 * OPERATIONS)
def reference_digest(seq, nranks=2):
    value = sum(seq * nranks + rank + 1 for rank in range(nranks))
    return hashlib.sha256(struct.pack("<f", value) * ELEMENTS).hexdigest()


def operations(files, job, variant, rank, nranks=2):
    rows = read_rows(files["operations.jsonl"], OPERATIONS, 2 << 20)
    require(len(rows) == OPERATIONS, "incomplete operation schedule")
    first = rows[0]
    require(
        re.fullmatch(GPU, first["gpu"])
        and re.fullmatch(r"[a-zA-Z0-9._-]{1,128}", first["host"])
        and re.fullmatch("[0-9a-f]{64}", first["comm_digest"])
        and re.fullmatch("[0-9a-f]{64}", first["library_sha256"]),
        "invalid GPU, host, communicator or library",
    )
    nonces = set()
    last_timer = 0
    for seq, row in enumerate(rows):
        case = case_name(seq, nranks)
        require(
            "wait" not in row
            and row["job"] == job
            and row["variant"] == variant
            and uint(row["rank"]) == rank
            and uint(row["nranks"]) == nranks
            and uint(row["seq"]) == seq
            and row["case"] == case
            and uint(row["nccl"]) == 22903
            and uint(row["channels"]) == 2
            and uint(row["count"]) == ELEMENTS
            and uint(row["pid"], 1) == first["pid"]
            and row.get("transport", "socket") == first.get("transport", "socket")
            and all(row[k] == first[k] for k in ("host", "gpu", "comm_digest", "library_sha256")),
            f"{job} rank {rank} operation {seq}: identity or schedule mismatch",
        )
        require(
            row["verified"] is True
            and row["expected_sha256"] == reference_digest(seq, nranks)
            and row["output_sha256"] == row["expected_sha256"],
            "failed reduction verification",
        )
        nonce = uint(row["nonce"], 1)
        seed = f"{row['comm_digest']}-{seq}".encode()
        require(
            nonce not in nonces and nonce == int.from_bytes(hashlib.sha256(seed).digest()[:8], "big"),
            "reused or misbound operation nonce",
        )
        nonces.add(nonce)
        start = uint(row["start_ns"], 1)
        delay = LATE_NS if case == f"late{rank}" else 0
        require(
            start == first["start_ns"] + (2_000_000_000 + (seq - 1) * 600_000_000 if seq else 0)
            and uint(row["injected_ns"]) == delay
            and uint(row["arrival_ns"], 1) >= start + delay
            and uint(row["host_elapsed_ns"], 1) == uint(row["host_api_ns"]) + uint(row["host_sync_ns"])
            and uint(row["cuda_elapsed_ns"], 1),
            "invalid elapsed time or scheduled injection",
        )
        if variant == "measured":
            require(isinstance(row["probe"], dict), "missing wait journal")
            journal = row.pop("probe")
            row["wait"] = probe_summary(journal, nonce, rank, nranks)
            require(
                journal["header"][10] <= start <= row["arrival_ns"] <= journal["header"][11]
                and last_timer < journal["header"][9]
                and row["wait"]["all_channel_lower_ns"] <= row["cuda_elapsed_ns"],
                "wait journal inconsistent with the local operation",
            )
            last_timer = journal["header"][12]
            if seq:
                check_sequence(rows[seq - 1]["wait"], row["wait"])
        else:
            require(row["probe"] is None, "reference binary included a wait journal")
    return rows


def channel_marker(event, row):
    markers = [r for r in event["resources"] if r["kind"] == "nccl_kernel_channels"]
    require(len(markers) == 1, "missing or duplicate channel marker")
    marker = markers[0]
    token = base64.b64decode(marker["opaque_id"], validate=True).decode("ascii")
    require(
        re.fullmatch("v1:[0-9a-f]{16}", token)
        and marker.get("partial", False) is False
        and marker["scope"] == row["host"]
        and uint(marker["generation"], 1) == event["collective"]["membership_epoch"]
        and bin(int(token[3:], 16)).count("1") == row["channels"],
        "invalid channel marker",
    )
    if "wait" in row and row["wait"]["mask"] != token[3:]:
        raise ConflictingMask("journal and SDK channel masks disagree")
    return token[3:]


def sdk_channels(files, rows):
    first = rows[0]
    info = json.loads(files["identity.json"], object_pairs_hook=unique)
    mapping = json.loads(files["map.json"], object_pairs_hook=unique)
    stats = json.loads(files["stats.json"], object_pairs_hook=unique)
    gpu = first["gpu"][4:].replace("-", "").lower()
    require(
        info["host"] == first["host"] == mapping["host_id"]
        and mapping["job_id"] == first["job"]
        and uint(info["rank"]) == first["rank"]
        and uint(info["pid"], 1) == first["pid"]
        and info["device"] == gpu
        and info["source"] == f"activity-{first['job']}-{first['rank']}",
        "SDK process or GPU mismatch",
    )
    require(isinstance(mapping["devices"], list) and len(mapping["devices"]) == 1, "ambiguous SDK device map")
    mapped = mapping["devices"][0]
    require(
        mapped["uuid"] == gpu
        and mapped["source"] == info["source"]
        and uint(mapped["epoch"], 1) == 1
        and uint(mapped["generation"], 1) == 1,
        "wrong SDK device map",
    )
    events = read_rows(files["events.jsonl"])
    receipts = read_rows(files["streams.jsonl"])
    require(
        stats["closed"] is True
        and stats["errors"] == []
        and stats["shutdown_error"] is False
        and uint(stats["cupti_dropped"]) == 0
        and uint(stats["events"]) == len(events)
        and uint(stats["control"]) == len(receipts),
        "incomplete SDK delivery",
    )
    groups, marks, streams = set(), {}, {}
    for event in events:
        require(event["job_id"] == first["job"] and event["host_id"] == first["host"], "foreign SDK event")
        source = event["id"]["source_instance"]
        require(
            isinstance(source, str) and 0 < len(source) <= 256 and uint(event["id"]["sequence"], 1),
            "invalid SDK event identity",
        )
        require(streams.setdefault(source, event["provider"]) == event["provider"], "mixed source")
        data = event.get("collective")
        if not data:
            continue
        operation = data["operation"]
        sequence = uint(data["sequence"])
        require(
            event["provider"] == "etrace-nccl"
            and uint(event["contract_revision"]) == 1
            and data["rank_space"] == "RANK_LOCAL"
            and uint(data["rank"]) == first["rank"]
            and sorted(map(uint, data["members"])) == list(range(first["nranks"]))
            and sequence < OPERATIONS
            and operation["name"] == "AllReduce"
            and operation["dtype"] == "ncclFloat32"
            and uint(operation["count"]) == ELEMENTS
            and uint(data["bytes"]) == ELEMENTS * 4
            and data["sequence_namespace"] == "nccl_v5:AllReduce"
            and re.fullmatch("nccl-[0-9a-f]{16}", data["group_uuid"]),
            "unexpected SDK collective",
        )
        groups.add((data["group_uuid"], uint(data["membership_epoch"], 1)))
        if data["phase"] != "DEVICE_COMPLETE":
            continue
        device = data["device"]
        require(
            data["phase_origin"] == "nccl_proxy_callback"
            and data["outcome"] == "SATISFIED"
            and device["kind"] == "gpu"
            and device["scope"] == first["host"]
            and uint(device["generation"], 1) == mapped["generation"]
            and device.get("partial", False) is False
            and device["opaque_id"] == base64.b64encode(gpu.encode()).decode()
            and sequence not in marks,
            "conflicting SDK completion",
        )
        marks[sequence] = dict(event=event["id"], mask=channel_marker(event, rows[sequence]))
    closed = set()
    for receipt in receipts:
        source = receipt["source"]
        require(
            source in streams
            and source not in closed
            and receipt["provider"] == streams[source]
            and receipt["job"] == first["job"]
            and receipt["host"] == first["host"]
            and type(receipt["closed"]) is bool
            and uint(receipt["dropped"]) == 0
            and uint(receipt["sent"]) == uint(receipt["last"]),
            "invalid SDK receipt",
        )
        if receipt["closed"]:
            closed.add(source)
    audit = receipt_audit(events, receipts)
    require(
        not any(audit[k] for k in ("receipt_drops", "receipt_mismatches", "gap_events"))
        and len(groups) == 1
        and marks.keys() == set(range(OPERATIONS)),
        "missing terminal receipts, communicator or completion sequences",
    )
    group, epoch = groups.pop()
    return dict(group=group, epoch=epoch, completions=marks, receipt_audit=audit)


def sdk_evidence(files, rows):
    # Standalone hardware journals cannot replace an independently delivered SDK
    # stream. Preserve the distinction even if one of the two hosts lost events.
    if not files.get("events.jsonl"):
        return dict(status="UNVERIFIED", reason="no SDK events")
    try:
        return dict(status="MASKS_MATCHED", **sdk_channels(files, rows))
    except ConflictingMask:
        raise
    except (ValueError, TypeError, AttributeError, KeyError, IndexError) as exc:
        return dict(status="UNVERIFIED", reason=str(exc))


def trial(rows, iteration, target, rings, incoming, outbound):
    late = (iteration % 2) * (len(rows) - 1)
    seq = 2 + 3 * iteration
    controls = rows[target][seq - 1 : seq + 2]
    delayed = controls[1]
    impact = {}
    for kind in ("cuda", "host"):
        before, observed, recovery = [row[kind + "_elapsed_ns"] for row in controls]
        impact[kind] = dict(
            control_ns=before,
            late_ns=observed,
            recovery_ns=recovery,
            delta_ns=observed - (before + recovery) / 2,
        )
    return dict(
        iteration=iteration + 1,
        seq=seq,
        late_rank=late,
        waiting_rank=target,
        late_host_local=rows[late][seq]["host"] == delayed["host"],
        ring_hops=ring.distances(rings, late, target),
        receive_transport=incoming[target],
        send_transport=outbound[target],
        nonce=delayed["nonce"],
        wall=impact,
        wait=delayed.get("wait"),
        control_wait=controls[0].get("wait"),
        recovery_wait=controls[2].get("wait"),
        late_rank_wait=rows[late][seq].get("wait"),
        arrival_slack_ns=[
            rank[seq]["arrival_ns"] - rank[seq]["start_ns"] - rank[seq]["injected_ns"] for rank in rows
        ],
    )


def check_controller(path, job, rows):
    if not path.exists() and not path.is_symlink():
        require(len(rows) == 2 and rows[0][0].get("transport", "socket") == "socket",
                "missing 16-rank controller record or eRDMA controller record")
        return None
    require(
        path.is_file() and not path.is_symlink() and path.stat().st_size <= 16384, "invalid controller record"
    )
    raw = path.read_bytes()
    control = json.loads(raw, object_pairs_hook=unique)
    require(
        control["job"] == job
        and uint(control["start_ns"], 1) == rows[0][0]["start_ns"]
        and isinstance(control["ranks"], list)
        and len(control["ranks"]) == len(rows),
        "wrong controller run",
    )
    for identity, operations_rank in zip(control["ranks"], rows):
        fields = (
            "rank",
            "job",
            "variant",
            "nranks",
            "pid",
            "gpu",
            "host",
            "comm_digest",
            "library_sha256",
            "nccl",
            "count",
            "channels",
        )
        first = operations_rank[0]
        require(
            identity["ready"] is True
            and identity.get("transport", "socket") == first.get("transport", "socket")
            and all(type(identity[k]) is type(first[k]) and identity[k] == first[k] for k in fields),
            "controller and rank disagree",
        )
    return hashlib.sha256(raw).hexdigest()


def job_size(job, variant):
    owner, nranks = geometry(job)
    require(variant == owner, "incorrect variant for protocol job")
    return nranks


def host_inputs(root, job, host, width):
    stem = root / f"{job}-{host}"
    for ext in (".tgz", ".sha256"):
        item = stem.with_suffix(ext)
        require(item.is_file() and not item.is_symlink(), "expected regular protocol archive and manifest")
    manifest = stem.with_suffix(".sha256")
    require(manifest.stat().st_size <= 1 << 20, "oversized manifest")
    digest = hashlib.sha256(manifest.read_bytes()).hexdigest()
    files = archive(root, job, host)
    if width == 1:
        yield host, files, digest
        return
    found = {name for name in files if name.endswith("operations.jsonl")}
    ranks = range(host * width, (host + 1) * width)
    require(found == {f"{rank}/operations.jsonl" for rank in ranks}, "missing or foreign rank archive")
    for rank in ranks:
        prefix = f"{rank}/"
        selected = {k[len(prefix) :]: data for k, data in files.items() if k.startswith(prefix)}
        if rank == host * width:
            selected.update({k: data for k, data in files.items() if k.startswith("counters/")})
        yield rank, selected, digest


def summarize_kinds(samples, control_max=None):
    if not samples or "by_kind" not in samples[0]:
        return None
    grouped = {}
    for kind in samples[0]["by_kind"]:
        records = [s["by_kind"][kind] for s in samples if s["by_kind"][kind]["rows"]]
        waits = [r["all_channel_lower_ns"] for r in records]
        grouped[kind] = dict(
            observations_with_rows=len(records),
            rows=sum(r["rows"] for r in records),
            failed_polls=sum(r["failed_polls"] for r in records),
            all_channel_lower_ns=distribution(waits),
            positive_intersections=sum(w > 0 for w in waits) if waits else None,
            above_control_max=sum(w > control_max for w in waits)
            if waits and control_max is not None
            else None,
        )
    return grouped


def kind_combination(sample, control_max):
    if sample["all_channel_lower_ns"] <= control_max:
        return "none"
    individual = [
        kind for kind, stats in sample["by_kind"].items() if stats["all_channel_lower_ns"] > control_max
    ]
    return "+".join(individual) or "combined_only"


def summarize(trials, control_wait):
    samples = [t["wait"] for t in trials if t["wait"] is not None]
    waits = [s["all_channel_lower_ns"] for s in samples]
    # Use the same observed reference across strata and overlapping wait kinds.
    # This is a descriptive count, not a significance or attribution test.
    control_max = control_wait["maximum"] if control_wait else None
    by_kind = summarize_kinds(samples, control_max)
    return dict(
        observations=len(trials),
        all_channel_lower_ns=distribution(waits),
        positive_intersections=sum(w > 0 for w in waits) if waits else None,
        above_control_max=sum(w > control_max for w in waits) if waits else None,
        by_kind=by_kind,
        kinds_above_control_max=Counter(kind_combination(s, control_max) for s in samples)
        if by_kind
        else None,
        cuda_delta_ns=distribution(t["wall"]["cuda"]["delta_ns"] for t in trials),
        host_delta_ns=distribution(t["wall"]["host"]["delta_ns"] for t in trials),
    )


def stratify(trials, channels, control_wait):
    groups = {}
    for trial_row in trials:
        keys = dict(
            rank=trial_row["waiting_rank"],
            late_rank=trial_row["late_rank"],
            iteration=trial_row["iteration"],
            host_relation="same" if trial_row["late_host_local"] else "other",
        )
        for channel in channels:
            keys[f"hops_on_channel_{channel}"] = trial_row["ring_hops"][channel]
            keys[f"transport_on_channel_{channel}"] = trial_row["receive_transport"][channel]
            keys[f"send_transport_on_channel_{channel}"] = trial_row["send_transport"][channel]
        for name, key in keys.items():
            groups.setdefault(name, {}).setdefault(str(key), []).append(trial_row)
    return {
        name: {k: summarize(sample, control_wait) for k, sample in entries.items()}
        for name, entries in groups.items()
    }


def audit_job(root, job, variant, *, erdma=False):
    nranks = job_size(job, variant)
    width = nranks // 2
    network = RingNetwork() if erdma else None
    rows, ranks, links, outbound = [], [], [], []
    for host in range(2):
        for rank, files, digest in host_inputs(root, job, host, width):
            rank_rows = operations(files, job, variant, rank, nranks)
            first = rank_rows[0]
            require(first.get("transport", "socket") == ("erdma" if erdma else "socket"),
                    "unexpected requested transport")
            if network is not None:
                network.add_rank(files, rank_rows)
            comm, edges, transports = ring.read_log(files["nccl.log"], first, network)
            sdk = sdk_evidence(files, rank_rows)
            if sdk["status"] == "MASKS_MATCHED":
                require(
                    sdk["group"] == f"nccl-{int(comm, 16):016x}", "SDK and NCCL log communicator mismatch"
                )
            ring.check_observations(edges, rank_rows, sdk)
            rows.append(rank_rows)
            links.append(edges)
            outbound.append(transports)
            ranks.append(
                dict(
                    rank=rank,
                    host=first["host"],
                    gpu=first["gpu"],
                    pid=first["pid"],
                    library_sha256=first["library_sha256"],
                    comm_digest=first["comm_digest"],
                    nccl_comm_id=comm,
                    manifest_sha256=digest,
                    sdk=sdk,
                )
            )
        require(
            len({r["host"] for r in ranks[-width:]}) == 1
            and len({r["library_sha256"] for r in ranks[-width:]}) == 1,
            "mixed hosts or binaries in a node archive",
        )
    rings = ring.cycles(links)
    incoming = ring.incoming(links, outbound)
    if network is not None:
        verification = network.verify(job)
        for edge in verification["links"]:
            incoming[edge["receiver"]][str(edge["channel"])] = edge["receive"]["mode"]
    require(
        len({r["host"] for r in ranks}) == 2
        and len({r["gpu"].lower() for r in ranks}) == nranks
        and len({(r["host"], r["pid"]) for r in ranks}) == nranks
        and len({r["nccl_comm_id"] for r in ranks}) == 1,
        "expected distinct hosts, processes and GPUs on the same communicator",
    )
    for sequence in zip(*rows):
        require(
            all(
                len({row[k] for row in sequence}) == 1
                for k in ("nonce", "comm_digest", "start_ns", "output_sha256")
            ),
            "cross-rank collective mismatch",
        )
        if variant == "measured":
            ring.check_flow([row["wait"] for row in sequence], ELEMENTS)
    sdk = [r["sdk"] for r in ranks if r["sdk"]["status"] == "MASKS_MATCHED"]
    require(len({(s["group"], s["epoch"]) for s in sdk}) <= 1, "SDK group mismatch")
    trials = [
        trial(rows, i, target, rings, incoming, outbound)
        for i in range(ROUNDS)
        for target in range(nranks)
        if target != (i % 2) * (nranks - 1)
    ]
    samples = [row["wait"] for group in rows for row in group if "wait" in row]
    references = [row for group in rows for row in group if row["case"] in ("control", "recovery")]
    control_wait = distribution(row["wait"]["all_channel_lower_ns"] for row in references if "wait" in row)
    result = dict(
        job=job,
        ranks=ranks,
        trials=trials,
        controller_sha256=check_controller(root / f"{job}.json", job, rows),
        sdk_channel_masks_matched=len(sdk) == nranks,
        sdk_matched_ranks=len(sdk),
        rings=rings,
        receive_transports=incoming,
        send_transports=outbound,
        strata=stratify(trials, rings, control_wait),
        **summarize(trials, control_wait),
        journal_count=len(samples),
        journal_version=samples[0]["version"] if samples else None,
        journal_by_kind=summarize_kinds(samples),
        calibration_exceptions=[
            dict(
                rank=row["rank"],
                seq=row["seq"],
                case=row["case"],
                bounds_ns=row["wait"]["unix_minus_global_elapsed_bounds_ns"],
            )
            for group in rows
            for row in group
            if "wait" in row and row["wait"]["minimum_calibration_disagreement_ns"]
        ],
        minimum_calibration_disagreement_ns=distribution(
            sample["minimum_calibration_disagreement_ns"] for sample in samples
        ),
        control_all_channel_lower_ns=control_wait,
        control_by_kind=summarize_kinds([row["wait"] for row in references if "wait" in row]),
        control_cuda_ns=distribution(item["cuda_elapsed_ns"] for item in references),
        control_host_ns=distribution(item["host_elapsed_ns"] for item in references),
    )
    if network is not None:
        result["erdma"] = verification
    return result, [row["output_sha256"] for row in rows[0]]


def analyze(root, jobs, *, erdma=False):
    require(len(jobs) == len(VARIANTS), "expected vendor, baseline and measured archives")
    sizes = {job_size(j, v) for j, v in zip(jobs, VARIANTS)}
    require(len(sizes) == 1, "mixed rank counts across variants")
    nranks = sizes.pop()
    groups, expected = {}, None
    for job, variant in zip(jobs, VARIANTS):
        result, outputs = audit_job(root, job, variant, erdma=erdma)
        if expected is None:
            expected = outputs
        require(expected == outputs, "different outputs between variants")
        groups[variant] = result
    require(
        all(g["rings"] == groups["measured"]["rings"] for g in groups.values()),
        "ring topology changed across variants",
    )
    require(
        all(g["receive_transports"] == groups["measured"]["receive_transports"] for g in groups.values()),
        "ring transport changed across variants",
    )
    if erdma:
        actual = groups["measured"]["erdma"]
        require(all(g["erdma"]["links"] == actual["links"] and placement(g["erdma"]) == placement(actual)
                    for g in groups.values()),
                "eRDMA routes changed across variants")
    for rank in range(nranks):
        hosts = [g["ranks"][rank] for g in groups.values()]
        require(
            len({(r["host"], r["gpu"]) for r in hosts}) == 1
            and len({r["library_sha256"] for r in hosts}) == 3,
            "variants changed placement or reused a library",
        )
    version = groups["measured"]["journal_version"]
    return dict(
        schema=f"etrace.nccl-wait-audit/v{version}",
        nranks=nranks,
        rounds=ROUNDS,
        channels=2,
        bytes=ELEMENTS * 4,
        injected_ns=LATE_NS,
        measurement="local_ring_simple_receive_wait" if version == 1 else "local_ring_simple_duplex_wait",
        all_wait_causes_covered=False,
        wall_estimator="late_minus_mean_of_control_and_recovery_on_waiting_rank",
        independent_provenance_verified=False,
        whole_gpu_idle_ns=None,
        query_l3=False,
        groups=groups,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--jobs", nargs=3, default=["vendor2", "baseline2", "measured2"])
    parser.add_argument("--erdma", action="store_true", help="require eRDMA routes and physical port evidence")
    args = parser.parse_args()
    report = analyze(args.directory, args.jobs, erdma=args.erdma)
    output = args.out
    if output.is_dir():
        output = output / "analysis.json"
    with output.open("x") as stream:
        json.dump(report, stream, indent=2, allow_nan=False)
        stream.write("\n")
    for name, summary in report["groups"].items():
        print(name, json.dumps({k: v for k, v in summary.items() if k not in ("ranks", "trials", "strata")}))


if __name__ == "__main__":
    os.umask(0o077)
    main()
