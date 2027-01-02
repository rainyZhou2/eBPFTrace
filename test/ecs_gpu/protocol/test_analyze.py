# SPDX-License-Identifier: Apache-2.0
import base64
import copy
import hashlib
import io
import json
from pathlib import Path
import tarfile
import tempfile
import unittest

import analyze as audit
from journal import intersection, union


def encode(value):
    return json.dumps(value).encode()


def lines(rows):
    return b"".join(encode(row) + b"\n" for row in rows)


def journal(nonce=123, rank=0, start=10000):
    mask = (1 << 63) | 2
    header = [
        1,
        nonce,
        4,
        0,
        0,
        mask,
        mask,
        2,
        start - 12,
        100,
        start - 10,
        start + 890,
        1000,
        start + 893,
        rank,
        2,
    ]
    records = [
        [nonce, channel, rank, 1 - rank, step, 0, 1, step, 2, begin, end, audit.ELEMENTS // 4]
        for channel, step, begin, end in (
            (63, 2, 200, 400),
            (1, 2, 300, 500),
            (63, 4, 600, 900),
            (1, 4, 700, 950),
        )
    ]
    return dict(header=header, records=records)


def duplex(nonce=123, rank=0, seq=1, slot=True):
    header = journal(nonce, rank)["header"]
    records = []
    for channel in (1, 63):
        if slot:
            records.append([nonce, 512 + channel, rank, 1 - rank, 1, 0, 0, 1, 2, 150, 200, 0])
        for kind in (0, 1):
            for step in range(4):
                expected = 8 * seq + 2 * (step + 1)
                final = expected if not kind else max(8, expected)
                sample = [
                    nonce,
                    channel + ((kind + (3 if step % 2 else 0)) << 8),
                    rank,
                    1 - rank,
                    expected,
                    0,
                    0,
                    final,
                    0,
                    0,
                    0,
                    0 if step % 2 else audit.ELEMENTS // 4,
                ]
                if step == 0 and (seq or not kind):
                    bounds = {
                        (0, 1): (300, 500),
                        (0, 63): (400, 700),
                        (1, 1): (450, 600),
                        (1, 63): (250, 450),
                    }
                    begin, end = bounds[kind, channel]
                    sample[5:11] = [expected - 2, expected - 2, final, 2, begin, end]
                records.append(sample)
    header[0], header[2] = 2, len(records)
    return dict(header=header, records=records)


class WaitTest(unittest.TestCase):
    def test_duplex_uses_union_per_channel_and_conservative_intersection(self):
        result = audit.probe_summary(duplex(), 123, 0)
        self.assertEqual(result["version"], 2)
        self.assertEqual(result["received_elements"], audit.ELEMENTS)
        self.assertEqual(result["sent_elements"], audit.ELEMENTS)
        self.assertEqual(result["steps"]["send"]["63"], [10, 16])
        self.assertEqual(result["intersection_globaltimer"], [(150, 200), (300, 600)])
        self.assertEqual(result["all_channel_lower_ns"], 350)
        self.assertEqual(result["single_peer_globaltimer"], {"1": [(150, 200), (300, 600)]})
        self.assertEqual(result["mixed_peer_wait_ns"], 0)
        self.assertEqual(result["by_kind"]["direct_write"]["all_channel_lower_ns"], 50)
        self.assertEqual(result["by_kind"]["receive"]["all_channel_lower_ns"], 100)
        self.assertEqual(result["by_kind"]["send_credit"]["all_channel_lower_ns"], 0)
        self.assertEqual(result["by_kind"]["empty_send_credit"]["rows"], 4)
        without_slots = audit.probe_summary(duplex(slot=False), 123, 0)
        self.assertEqual(without_slots["by_kind"]["direct_write"]["rows"], 0)
        self.assertEqual(without_slots["all_channel_lower_ns"], 300)

    def test_different_ring_neighbors_do_not_support_single_peer_wait(self):
        row = next(operation_rows("measured", 0, 16))
        result = audit.probe_summary(row["probe"], row["nonce"], 0, 16)
        self.assertEqual(result["all_channel_lower_ns"], 300)
        self.assertEqual(result["single_peer_globaltimer"], {})
        self.assertEqual(result["mixed_peer_wait_ns"], 300)

    def test_concurrent_send_to_another_peer_remains_unassigned(self):
        sample = duplex()
        sample["header"][15] = 16
        expanded = []
        for row in sample["records"]:
            kind = row[1] >> 8
            if kind in (1, 2, 4):
                row[3] = 15
            if kind != 2 and row[11]:
                row[11] = 32768
            expanded.append(row)
            if row[4] == 16:
                for step in range(18, 130, 2):
                    extension = row.copy()
                    extension[4:11] = [step, 0, 0, step, 0, 0, 0]
                    if step % 4 == 2:
                        extension[1] -= 3 << 8
                        extension[11] = 32768
                    expanded.append(extension)
        sample["records"] = expanded
        sample["header"][2] = len(expanded)
        result = audit.probe_summary(sample, 123, 0, 16)
        self.assertEqual(result["all_channel_lower_ns"], 350)
        self.assertEqual(result["single_peer_globaltimer"], {"15": [(150, 200)]})
        self.assertEqual(result["mixed_peer_wait_ns"], 300)

    def test_invalid_duplex_lane_or_record_fails_closed(self):
        for index, field, value in (
            (0, 1, 5 << 8 | 1),
            (0, 4, 2),
            (0, 7, 2),
            (0, 11, 1),
            (1, 1, 65),
            (2, 11, 1),
            (3, 4, 13),
            (5, 5, 7),
            (5, 11, 1),
            (6, 4, 10),
        ):
            sample = duplex()
            sample["records"][index][field] = value
            with self.subTest(index=index, field=field), self.assertRaises(ValueError):
                audit.probe_summary(sample, 123, 0)
        sample = duplex()
        sample["records"].insert(0, sample["records"][0])
        sample["header"][2] += 1
        with self.assertRaisesRegex(ValueError, "direct write"):
            audit.probe_summary(sample, 123, 0)
        sample = duplex()
        sample["header"][0] = 1
        with self.assertRaisesRegex(ValueError, "kind"):
            audit.probe_summary(sample, 123, 0)

    def test_duplex_requires_matching_steps_on_opposite_end(self):
        waits = [audit.probe_summary(duplex(rank=n), 123, n) for n in (0, 1)]
        audit.ring.check_flow(waits, audit.ELEMENTS)
        waits[1]["steps"]["send"]["1"][1] += 2
        with self.assertRaisesRegex(ValueError, "steps"):
            audit.ring.check_flow(waits, audit.ELEMENTS)
        waits[1] = audit.probe_summary(journal(rank=1), 123, 1)
        with self.assertRaisesRegex(ValueError, "mixed journal"):
            audit.ring.check_flow(waits, audit.ELEMENTS)

    def test_sparse_channels_multiple_steps_and_calibration(self):
        result = audit.probe_summary(journal(), 123, 0)
        self.assertEqual(result["mask"], "8000000000000002")
        self.assertEqual(result["all_channel_lower_ns"], 300)
        self.assertEqual(result["intersection_globaltimer"], [(300, 400), (700, 900)])
        self.assertEqual(result["unix_minus_global_elapsed_bounds_ns"], [0, 5])
        self.assertEqual(result["minimum_calibration_disagreement_ns"], 0)
        changed = journal()
        changed["header"][12] += 10
        self.assertEqual(audit.probe_summary(changed, 123, 0)["minimum_calibration_disagreement_ns"], 5)

    def test_union_before_intersection_and_half_open_endpoints(self):
        left = union([(200, 500), (100, 300), (400, 500)])
        right = union([(50, 100), (200, 300), (305, 400), (500, 600)])
        self.assertEqual(intersection(left, right), [(200, 300), (305, 400)])

    def test_zero_or_single_poll_and_same_timer_tick_give_no_duration(self):
        probe = journal()
        probe["records"][0][5:11] = [0, 0, 2, 0, 0, 0]
        probe["records"][1][5:11] = [1, 1, 2, 1, 300, 0]
        probe["records"][2][10] = 600
        result = audit.probe_summary(probe, 123, 0)
        self.assertEqual(result["all_channel_lower_ns"], 0)

    def test_dropped_incomplete_or_misbound_journal(self):
        for index, bad in [
            (0, True),
            (1, 124),
            (2, 3),
            (3, 1),
            (4, 1),
            (5, 3),
            (6, 0),
            (7, 1),
            (8, 11000),
            (9, 800),
            (10, 99999),
            (12, 100),
            (14, 1),
            (15, 3),
        ]:
            probe = journal()
            probe["header"][index] = bad
            with self.subTest(index=index), self.assertRaises(ValueError):
                audit.probe_summary(probe, 123, 0)

    def test_invalid_receive_row(self):
        for index, bad in enumerate([1, 2, 1, 0, 0, 2, 2, 1, 1, 99, 1001, 0]):
            probe = journal()
            probe["records"][0][index] = bad
            with self.subTest(index=index), self.assertRaises(ValueError):
                audit.probe_summary(probe, 123, 0)
        probe = journal()
        probe["records"][2][4] = 2
        with self.assertRaisesRegex(ValueError, "step"):
            audit.probe_summary(probe, 123, 0)
        probe = journal()
        probe["records"][2][11] -= 1
        with self.assertRaisesRegex(ValueError, "element"):
            audit.probe_summary(probe, 123, 0)


def operation_rows(variant, rank, nranks=2):
    comm = hashlib.sha256(variant.encode()).hexdigest()
    node = rank // (nranks // 2)
    lib = hashlib.sha256(f"{variant}-{node}".encode()).hexdigest()
    for seq in range(19):
        nonce = int.from_bytes(hashlib.sha256(f"{comm}-{seq}".encode()).digest()[:8], "big")
        start = 10**18 + (0 if seq == 0 else 2_000_000_000 + (seq - 1) * 600_000_000)
        case = audit.case_name(seq, nranks)
        injected = 250_000_000 if case == f"late{rank}" else 0
        extra = (250 if rank else -25) if case.startswith("late") and not injected else 0
        probe = journal(nonce, rank, start) if variant == "measured" else None
        if probe:
            probe["header"][15] = nranks
            probe["header"][9] += start
            probe["header"][11] += injected
            probe["header"][12] += start + injected
            probe["header"][13] += injected
            for record in probe["records"]:
                record[3] = (rank - (1 if record[1] == 1 else -1)) % nranks
                record[11] = (1048576 if nranks == 2 else 1966080) // 4
                record[4] += seq * 4
                record[7] += seq * 4
                record[9] += start
                record[10] += start
        yield dict(
            job=variant + ("2" if nranks == 2 else "f16"),
            variant=variant,
            rank=rank,
            nranks=nranks,
            seq=seq,
            case=case,
            nonce=nonce,
            comm_digest=comm,
            gpu=f"GPU-abcdef01-1111-2222-3333-{rank:012d}",
            pid=100 + rank,
            host=f"node{node}",
            library_sha256=lib,
            nccl=22903,
            count=1 << 20,
            channels=2,
            verified=True,
            output_sha256=audit.reference_digest(seq, nranks),
            expected_sha256=audit.reference_digest(seq, nranks),
            start_ns=start,
            arrival_ns=start + injected + rank,
            injected_ns=injected,
            host_api_ns=100,
            host_sync_ns=500 + 2 * extra,
            host_elapsed_ns=600 + 2 * extra,
            cuda_elapsed_ns=500 + extra,
            probe=probe,
        )


def capture(variant, rank, nranks=2):
    rows = list(operation_rows(variant, rank, nranks))
    first = rows[0]
    job, host = first["job"], first["host"]
    gpu = first["gpu"][4:].replace("-", "")
    source = f"activity-{job}-{rank}"
    marker = dict(
        kind="nccl_kernel_channels",
        scope=host,
        generation=1,
        opaque_id=base64.b64encode(b"v1:8000000000000002").decode(),
    )
    device = dict(kind="gpu", scope=host, generation=1, opaque_id=base64.b64encode(gpu.encode()).decode())
    events = [
        dict(
            host_id=host,
            job_id=job,
            provider="etrace-nccl",
            contract_revision=1,
            id=dict(source_instance="nccl", sequence=n + 1),
            resources=[marker],
            collective=dict(
                phase="DEVICE_COMPLETE",
                phase_origin="nccl_proxy_callback",
                outcome="SATISFIED",
                group_uuid="nccl-0000000000000032",
                membership_epoch=1,
                rank=rank,
                members=list(range(nranks)),
                sequence=n,
                sequence_namespace="nccl_v5:AllReduce",
                rank_space="RANK_LOCAL",
                device=device,
                bytes=4 << 20,
                operation=dict(name="AllReduce", count=1 << 20, dtype="ncclFloat32"),
            ),
        )
        for n in range(19)
    ]
    log = (
        f"{host}:{100 + rank}:11 [0] NCCL INFO ncclCommInitRank comm 0xA rank {rank} nranks {nranks} "
        f"cudaDev 0 nvmlDev {rank % (nranks // 2)} busId 0000 commId 0x32 - Init COMPLETE\n"
    )
    for channel, direction in ((1, 1), (63, -1)):
        prev, following = (rank - direction) % nranks, (rank + direction) % nranks
        width = nranks // 2
        log += f"{host}:{100 + rank}:11 [0] NCCL INFO Ring {channel:02d} : {prev} -> {rank} -> {following}\n"
        prefix = f"{host}:{100 + rank}:11 [0] NCCL INFO Channel {channel:02d}/0 : "
        current = f"{rank}[{rank % width}]"
        mode = "via P2P/CUMEM" if rank // width == following // width else "[send] via NET/Socket/0"
        log += f"{prefix}{current} -> {following}[{following % width}] {mode}\n"
        if rank // width != prev // width:
            log += f"{prefix}{prev}[{prev % width}] -> {current} [receive] via NET/Socket/0\n"
    return {
        "operations.jsonl": lines(rows),
        "nccl.log": log.encode(),
        "events.jsonl": lines(events),
        "identity.json": encode(dict(host=host, rank=rank, pid=100 + rank, device=gpu, source=source)),
        "map.json": encode(
            dict(job_id=job, host_id=host, devices=[dict(uuid=gpu, source=source, generation=1, epoch=1)])
        ),
        "stats.json": encode(
            dict(closed=True, errors=[], shutdown_error=False, cupti_dropped=0, events=len(events), control=1)
        ),
        "streams.jsonl": lines(
            [
                dict(
                    host=host,
                    job=job,
                    source="nccl",
                    provider="etrace-nccl",
                    closed=True,
                    dropped=0,
                    sent=19,
                    last=19,
                )
            ]
        ),
    }


def archive(root, variant, rank, files, suffix="2"):
    job = variant + suffix
    blob = root / f"{job}-{rank}.tgz"
    with tarfile.open(blob, "w:gz") as out, blob.with_suffix(".sha256").open("x") as manifest:
        for key, data in files.items():
            entry = tarfile.TarInfo(job + "/" + key)
            entry.size = len(data)
            out.addfile(entry, io.BytesIO(data))
            manifest.write(hashlib.sha256(data).hexdigest() + "  " + entry.name + "\n")


def archive16(root, variant, reverse=False):
    ranks = []
    fields = (
        "job",
        "variant",
        "rank",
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
    for node in range(2):
        files = {}
        for rank in range(8 * node, 8 * node + 8):
            captured = capture(variant, rank, 16)
            first = json.loads(captured["operations.jsonl"].splitlines()[0])
            ranks.append(dict(ready=True, **{k: first[k] for k in fields}))
            if reverse:
                log = captured["nccl.log"]
                captured["nccl.log"] = (
                    log.replace(b" 01", b" 99").replace(b" 63", b" 01").replace(b" 99", b" 63")
                )
            files.update({f"{rank}/{key}": value for key, value in captured.items()})
        archive(root, variant, node, files, "f16")
    controller = dict(job=variant + "f16", start_ns=10**18, ranks=ranks)
    (root / f"{variant}f16.json").write_bytes(encode(controller))


class AnalyzeTest(unittest.TestCase):
    def test_duplex_archives_and_boundaries(self):
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            for variant in audit.VARIANTS:
                for rank in range(2):
                    files = capture(variant, rank)
                    if variant == "measured":
                        data = audit.read_rows(files["operations.jsonl"])
                        for seq, row in enumerate(data):
                            probe = duplex(row["nonce"], rank, seq, slot=False)
                            probe["header"] = row["probe"]["header"]
                            probe["header"][0:3] = [2, row["nonce"], len(probe["records"])]
                            for record in probe["records"]:
                                if record[8]:
                                    record[9] += row["start_ns"]
                                    record[10] += row["start_ns"]
                            row["probe"] = probe
                        files["operations.jsonl"] = lines(data)
                    archive(root, variant, rank, files)
            result = audit.analyze(root, ["vendor2", "baseline2", "measured2"])
            self.assertEqual(result["schema"], "etrace.nccl-wait-audit/v2")
            self.assertFalse(result["all_wait_causes_covered"])
            measured = result["groups"]["measured"]
            self.assertEqual(measured["all_channel_lower_ns"]["p50"], 300)
            self.assertEqual(measured["by_kind"]["receive"]["positive_intersections"], 6)
            self.assertEqual(measured["by_kind"]["direct_write"]["observations_with_rows"], 0)
            self.assertIsNone(measured["by_kind"]["direct_write"]["all_channel_lower_ns"])
            self.assertEqual(measured["above_control_max"], 0)
            self.assertEqual(measured["kinds_above_control_max"], {"none": 6})

    def test_reject_wrong_transport_and_hidden_cross_host_edge(self):
        files = capture("measured", 0, 16)
        row = next(operation_rows("measured", 0, 16))
        for bad in (b"NET/IB/0", b"P2P/CUMEM"):
            with self.subTest(mode=bad), self.assertRaisesRegex(ValueError, "transport"):
                audit.ring.read_log(files["nccl.log"].replace(b"NET/Socket/0", bad), row)
        filtered = b"\n".join(line for line in files["nccl.log"].splitlines() if b"[receive]" not in line)
        with self.assertRaisesRegex(ValueError, "missing ring connector"):
            audit.ring.read_log(filtered, row)

    def test_two_host_sixteen_rank_cohorts(self):
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            jobs = [v + "f16" for v in audit.VARIANTS]
            for variant in audit.VARIANTS:
                archive16(root, variant)
            report = audit.analyze(root, jobs)
            measured = report["groups"]["measured"]
            self.assertEqual(measured["sdk_matched_ranks"], 16)
            self.assertEqual(measured["journal_count"], 304)
            self.assertEqual(measured["observations"], 90)
            self.assertEqual(measured["all_channel_lower_ns"]["n"], 90)
            self.assertEqual(measured["trials"][0]["wait"]["received_elements"], 1966080)
            self.assertEqual(measured["trials"][0]["ring_hops"], {"1": 1, "63": 15})
            self.assertEqual(measured["trials"][15]["late_rank"], 15)
            strata = measured["strata"]
            self.assertEqual(strata["host_relation"]["same"]["observations"], 42)
            self.assertEqual(strata["host_relation"]["other"]["observations"], 48)
            self.assertEqual(strata["iteration"]["1"]["observations"], 15)
            self.assertEqual(strata["hops_on_channel_63"]["1"]["observations"], 6)
            self.assertEqual(strata["rank"]["0"]["observations"], 3)
            self.assertEqual(strata["rank"]["1"]["observations"], 6)
            self.assertEqual(strata["rank"]["15"]["observations"], 3)
            (root / "measuredf16.json").unlink()
            with self.assertRaisesRegex(ValueError, "missing 16-rank controller"):
                audit.analyze(root, jobs)

    def test_reject_inconsistent_world_and_topology_across_samples(self):
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            with self.assertRaisesRegex(ValueError, "mixed rank counts"):
                audit.analyze(root, ["vendor2", "baselinef16", "measuredf161"])
            for variant in audit.VARIANTS:
                archive16(root, variant, reverse=variant == "vendor")
            with self.assertRaisesRegex(ValueError, "topology changed"):
                audit.analyze(root, [v + "f16" for v in audit.VARIANTS])

    def test_two_closed_subrings_do_not_cover_the_communicator(self):
        links = []
        for rank in range(16):
            base = 8 * (rank // 8)
            pair = (base + (rank - 1) % 8, base + (rank + 1) % 8)
            links.append({1: pair, 63: pair})
        with self.assertRaisesRegex(ValueError, "disconnected"):
            audit.ring.cycles(links)

    def test_receive_predecessor_must_match_physical_channel(self):
        files = capture("measured", 0, 16)
        rows = audit.operations(files, "measuredf16", "measured", 0, 16)
        _, links, _ = audit.ring.read_log(files["nccl.log"], rows[0])
        rows[2]["wait"]["predecessors"]["1"] = 1
        with self.assertRaisesRegex(ValueError, "neighbors"):
            audit.ring.check_observations(links, rows, audit.sdk_evidence(files, rows))

    def test_replayed_journal_with_rewritten_nonce_fails_stream_order(self):
        for field, message in (("timer", "local operation"), ("step", "reused receive step")):
            rows = list(operation_rows("measured", 0))
            previous, current = [row["probe"] for row in rows[:2]]
            if field == "timer":
                current["header"][9] = previous["header"][12]
            else:
                current["records"][0][4] = previous["records"][2][4]
            with self.subTest(field=field), self.assertRaisesRegex(ValueError, message):
                audit.operations({"operations.jsonl": lines(rows)}, "measured2", "measured", 0)

    def test_controller_and_node_must_agree_before_publication(self):
        ranks = [list(operation_rows("baseline", n)) for n in range(2)]
        control = dict(
            job="baseline2",
            start_ns=ranks[0][0]["start_ns"],
            ranks=[dict(rank[0], ready=True) for rank in ranks],
        )
        with tempfile.TemporaryDirectory() as raw:
            path = Path(raw) / "baseline2.json"
            path.write_bytes(encode(control))
            self.assertEqual(
                audit.check_controller(path, "baseline2", ranks),
                hashlib.sha256(path.read_bytes()).hexdigest(),
            )
            control["ranks"][1]["pid"] = 99
            path.write_bytes(encode(control))
            with self.assertRaisesRegex(ValueError, "disagree"):
                audit.check_controller(path, "baseline2", ranks)

    def test_archives_and_signed_estimates_use_waiting_rank(self):
        with tempfile.TemporaryDirectory() as raw:
            root = Path(raw)
            for variant in audit.VARIANTS:
                for rank in range(2):
                    archive(root, variant, rank, capture(variant, rank))
            jobs = ["vendor2", "baseline2", "measured2"]
            result = audit.analyze(root, jobs)
            self.assertIsNone(result["whole_gpu_idle_ns"])
            self.assertFalse(result["query_l3"])
            self.assertIsNone(result["groups"]["baseline"]["all_channel_lower_ns"])
            measured = result["groups"]["measured"]
            self.assertTrue(measured["sdk_channel_masks_matched"])
            self.assertEqual(measured["journal_count"], 38)
            self.assertEqual(measured["control_cuda_ns"]["n"], 24)
            self.assertEqual(measured["positive_intersections"], 6)
            self.assertEqual(measured["all_channel_lower_ns"]["p50"], 300)
            self.assertEqual([x["wall"]["cuda"]["delta_ns"] for x in measured["trials"]], [250, -25] * 3)
            self.assertEqual([x["wall"]["host"]["delta_ns"] for x in measured["trials"]], [500, -50] * 3)
            with (root / "vendor2-0.sha256").open("r+") as f:
                f.write("0" * 64)
            with self.assertRaisesRegex(ValueError, "digest"):
                audit.analyze(root, jobs)

    def test_controls_cannot_be_forged_with_self_reported_verification(self):
        original = list(operation_rows("measured", 0))
        for change in (
            dict(seq=0),
            dict(case="late1"),
            dict(job="measured9"),
            dict(verified=1),
            dict(injected_ns=0),
            dict(pid=7),
            dict(nonce=1),
            dict(host_sync_ns=12),
            dict(start_ns=1),
            dict(probe=None),
            dict(variant="vendor"),
            dict(output_sha256="0" * 64, expected_sha256="0" * 64),
        ):
            rows = copy.deepcopy(original)
            rows[2].update(change)
            with self.subTest(fields=list(change)), self.assertRaises(ValueError):
                audit.operations({"operations.jsonl": lines(rows)}, "measured2", "measured", 0)

    def test_conflicting_marker_blocks_hardware_conclusion(self):
        files = capture("measured", 0)
        rows = audit.operations(files, "measured2", "measured", 0)
        events = audit.read_rows(files["events.jsonl"])
        events[0]["resources"][0]["opaque_id"] = base64.b64encode(b"v1:0000000000000003").decode()
        files["events.jsonl"] = lines(events)
        with self.assertRaisesRegex(ValueError, "masks disagree"):
            audit.sdk_evidence(files, rows)

    def test_no_sdk_claim_on_missing_or_incomplete_channel_evidence(self):
        rows = audit.operations(capture("measured", 0), "measured2", "measured", 0)
        self.assertEqual(audit.sdk_evidence({}, rows)["status"], "UNVERIFIED")
        for change in (
            {"scope": "wrong"},
            {"partial": True},
            {"generation": 2},
            {"opaque_id": base64.b64encode(b"v1:0000000000000000").decode()},
            {"opaque_id": base64.b64encode(b"v1:8000000000000002").decode()[:-3] + "h=="},
        ):
            files = capture("measured", 0)
            events = audit.read_rows(files["events.jsonl"])
            events[0]["resources"][0].update(change)
            files["events.jsonl"] = lines(events)
            self.assertEqual(audit.sdk_evidence(files, rows)["status"], "UNVERIFIED")
        files = capture("measured", 0)
        events = audit.read_rows(files["events.jsonl"])
        events[0]["collective"]["attempt"] = 1
        files["events.jsonl"] = lines(events)
        self.assertEqual(audit.sdk_evidence(files, rows)["status"], "UNVERIFIED")
        files = capture("measured", 0)
        files["streams.jsonl"] = files["streams.jsonl"].replace(b'"sent": 19', b'"sent": 18')
        self.assertEqual(audit.sdk_evidence(files, rows)["status"], "UNVERIFIED")
        files = capture("measured", 0)
        files["map.json"] = files["map.json"].replace(b'"generation": 1', b'"generation": 2')
        self.assertEqual(audit.sdk_evidence(files, rows)["status"], "UNVERIFIED")
