# SPDX-License-Identifier: Apache-2.0
import copy
import hashlib
import json
from pathlib import Path
import socket
import tarfile
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from inputs import encode
from serving_events import capture_serving, gateway_export, serving_targets

KEY = "a" * 32
MODEL = "organization/checkpoint"
REVISION = "d" * 40


def phase(name, at, **extra):
    return dict(
        provider="etrace-workload",
        contract_revision=1,
        id=dict(source_instance="scheduler"),
        stamp=stamp(at),
        workload_phase=dict(
            run_key="trial",
            engine_version="0.11.0",
            engine_epoch="2",
            measurement_scope="server",
            unit_key=KEY,
            branch="main",
            attempt="1",
            result="SATISFIED",
            workload_kind="vllm",
            phase=name,
            end=stamp(at),
            **extra,
        ),
    )


def stamp(at):
    return dict(
        raw_ns=str(at), normalized_ns=str(at), calibration_epoch="1", domain="unix", uncertainty_ns="1"
    )


def batch(at, generation):
    event = phase("PREFILL", at)
    del event["workload_phase"]
    event["batch_membership"] = dict(
        batch_id="b",
        batch_generation=str(generation),
        end=stamp(at),
        members=[dict(unit_key=KEY, branch="main", attempt="1")],
        phase="PREFILL" if generation == 1 else "DECODE",
        result="SATISFIED",
        engine_version="0.11.0",
        engine_epoch="2",
    )
    return event


class ServingEvents(unittest.TestCase):
    def setUp(self):
        self.config = dict(
            engine="vllm",
            engine_version="0.11.0",
            engine_epoch=2,
            model=MODEL,
            revision=REVISION,
            clock_error_ns=1,
        )
        self.events = [
            phase("REQUEST", 30),
            batch(40, 1),
            phase("OUTPUT", 40, token_index="0", output_tokens=2, batch_id="b", batch_generation="1"),
            batch(50, 2),
            phase("OUTPUT", 50, token_index="2", output_tokens=1, batch_id="b", batch_generation="2"),
            phase("FINISH", 50),
        ]
        self.gateway = {(KEY, 1): (20, 60, 1, 3, "SATISFIED")}

    def test_multi_token_emission_and_cancelled_attempt(self):
        self.gateway[KEY, 2] = (60, 120, 1, 0, "CANCELLED")
        for name in ("REQUEST", "CANCEL"):
            event = phase(name, 80)
            event["workload_phase"]["attempt"] = "2"
            if name == "CANCEL":
                event["workload_phase"]["result"] = "CANCELLED"
            self.events.append(event)
        cases, metrics = serving_targets(self.events, self.config, self.gateway)
        self.assertEqual([c[1] for c in cases], [self.events[2], self.events[4]])
        self.assertEqual(metrics["outcomes"], {"SATISFIED": 1, "CANCELLED": 1})
        self.assertEqual(metrics["server_ttft_ns"]["n"], 1)
        self.assertEqual(metrics["server_ttft_ns"]["p50"], 10)
        self.assertEqual(metrics["batches"], 2)

    def test_missing_or_stale_evidence(self):
        for mutate in (
            lambda e: e.pop(1),
            lambda e: e[2]["workload_phase"].update(token_index="1"),
            lambda e: e[4]["workload_phase"].update(batch_generation="1"),
            lambda e: e[4]["workload_phase"].update(engine_epoch="3"),
            lambda e: e[3]["batch_membership"]["members"][0].update(unit_key="b" * 32),
            lambda e: e[3]["batch_membership"].update(batch_generation="1"),
            lambda e: e[4]["id"].update(source_instance="restarted"),
            lambda e: e[2]["stamp"].update(uncertainty_ns="0"),
            lambda e: e[5]["workload_phase"].update(result="ERROR"),
            lambda e: e[2]["workload_phase"].update(end=stamp(49)),
            lambda e: e[5]["workload_phase"].update(end=stamp(61)),
            lambda e: e.insert(1, phase("FOREIGN", 32)),
            lambda e: e.insert(-1, batch(39, 3)),
            lambda e: e.insert(-1, batch(60, 3)),
            lambda e: e.insert(-1, phase("TPOT", 30, output_tokens=3)),
            lambda e: e.pop(),
        ):
            events = copy.deepcopy(self.events)
            mutate(events)
            with self.assertRaises(ValueError):
                serving_targets(events, self.config, self.gateway)

    def test_allows_overlap_but_rejects_concurrent_or_retired_attempts(self):
        self.events[3]["stamp"] = stamp(36)
        self.assertEqual(len(serving_targets(self.events, self.config, self.gateway)[0]), 2)
        for position, attempt, at in ((3, 2, 41), (6, 2, 46), (6, 1, 52)):
            events = copy.deepcopy(self.events)
            first = 3 if attempt == 1 else 1
            for event in events:
                item = event.get("workload_phase") or event["batch_membership"]["members"][0]
                item["attempt"] = str(first)
            admission = phase("REQUEST", at)
            cancel = phase("CANCEL", at)
            admission["workload_phase"]["attempt"] = str(attempt)
            cancel["workload_phase"].update(attempt=str(attempt), result="CANCELLED")
            events[position:position] = [admission, cancel]
            gateway = {(KEY, first): self.gateway[KEY, 1], (KEY, attempt): (40, 60, 1, 0, "CANCELLED")}
            with self.assertRaises(ValueError):
                serving_targets(events, self.config, gateway)

    def test_gateway_clock_and_count_mismatch(self):
        for begin, finish, count in [(35, 60, 3), (20, 46, 3), (20, 60, 4)]:
            with self.assertRaises(ValueError):
                serving_targets(self.events, self.config, {(KEY, 1): (begin, finish, 1, count, "SATISFIED")})

    def test_gateway_pinning_and_private_fields(self):
        raw = gateway_bytes("vllm", 20, 60)
        with self.assertRaisesRegex(ValueError, "digest"):
            gateway_export(raw, "f" * 64, "trial", self.config)
        raw = raw.replace(b'"branch"', b'"text":"sensitive","branch"')
        with self.assertRaisesRegex(ValueError, "unexpected"):
            gateway_export(raw, hashlib.sha256(raw).hexdigest(), "trial", self.config)


def gateway_bytes(engine, start, end):
    header = dict(
        schema="gateway-v1", job="trial", engine=engine, model=MODEL, revision=REVISION, origin="synthetic"
    )
    rows = [
        dict(
            unit_key=key,
            attempt=1,
            branch="main",
            accepted_ns=start,
            finished_ns=end,
            result="SATISFIED",
            output_tokens=1,
            clock_error_ns=1,
        )
        for key in (KEY, "b" * 32)
    ]
    return b"\n".join(map(encode, [header, *rows])) + b"\n"


class Ticket(SimpleNamespace):
    pass


def capture_fixture(root, engine):
    from serving_capture import observe_replica

    ids = {"internal-secret-a": KEY, "internal-secret-b": "b" * 32}
    version = {"sglang": "0.5.6", "vllm": "0.11.0"}[engine]
    out = root / "trial"
    start = time.time_ns()
    if engine == "vllm":
        requests = {rid: Ticket(request_id=rid, num_computed_tokens=1, num_prompt_tokens=1) for rid in ids}
        native = Ticket(
            num_scheduled_tokens=dict.fromkeys(ids, 1),
            total_num_scheduled_tokens=2,
            scheduled_cached_reqs=Ticket(req_ids=[], resumed_from_preemption=[]),
        )
        scheduler = Ticket(
            requests=requests,
            add_request=lambda request: None,
            schedule=lambda: native,
            update_from_output=lambda batch, result: result,
            finish_requests=lambda *args: None,
        )
    else:
        requests = [
            Ticket(rid=rid, output_ids=[], finished=lambda: True, finished_reason=Ticket(is_error=False))
            for rid in ids
        ]
        native = Ticket(reqs=requests, forward_mode=Ticket(name="EXTEND"))
        scheduler = Ticket(
            _add_request_to_queue=lambda req: None,
            run_batch=lambda batch: Ticket(),
            process_batch_result=lambda b, r: [q.output_ids.append(42) for q in b.reqs],
            abort_request=lambda request: None,
        )
    with (
        patch("importlib.metadata.version", return_value=version),
        patch("serving_capture.version", return_value=version),
    ):
        with observe_replica(
            scheduler,
            out,
            engine=engine,
            model=MODEL,
            revision=REVISION,
            epoch=2,
            clock_error_ns=1,
            request_identity=lambda rid: (ids[rid], 1),
        ):
            if engine == "vllm":
                for request in requests.values():
                    scheduler.add_request(request)
                outputs = [Ticket(request_id=rid, new_token_ids=[42], finish_reason=0) for rid in ids]
                scheduler.update_from_output(scheduler.schedule(), {0: Ticket(outputs=outputs)})
            else:
                for request in requests:
                    scheduler._add_request_to_queue(request)
                scheduler.process_batch_result(native, scheduler.run_batch(native))
    raw = gateway_bytes(engine, start, time.time_ns())
    (out / "gateway.jsonl").write_bytes(raw)
    with tarfile.open(root / "trial-0.tgz", "w:gz") as tar, (root / "trial-0.sha256").open("x") as manifest:
        for f in sorted(out.iterdir()):
            tar.add(f, arcname="trial/" + f.name)
            manifest.write(hashlib.sha256(f.read_bytes()).hexdigest() + "  trial/" + f.name + "\n")
    return hashlib.sha256(raw).hexdigest()


@unittest.skipUnless(hasattr(socket, "SO_PASSCRED"), "Linux sender credentials required")
class ServingCapture(unittest.TestCase):
    def test_scheduler_boundary_with_real_sdk_and_receipts(self):
        for engine in ("sglang", "vllm"):
            with self.subTest(engine=engine), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                pin = capture_fixture(root, engine)
                events, info, cases = capture_serving(root, "trial-0", "trial", pin)
                self.assertNotIn("internal-secret", json.dumps(events))
                self.assertEqual(info["declared_origin"], "synthetic")
                self.assertEqual(info["requests"], 2)
                self.assertEqual(len(cases), 2)
                self.assertNotEqual(cases[0][1]["id"], cases[1][1]["id"])
