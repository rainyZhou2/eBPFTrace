# SPDX-License-Identifier: Apache-2.0
"""Cross-check a closed scheduler capture against an independently pinned gateway export."""

from collections import Counter
from dataclasses import dataclass, field
import hashlib
import json
import re

from evidence import distribution
from inference_events import check_streams, read_stream, read_trial, unique_fields
from inputs import require


def number(value, minimum=0, maximum=(1 << 63) - 1):
    if isinstance(value, str) and re.fullmatch(r"0|[1-9][0-9]{0,18}", value):
        value = int(value)
    require(type(value) is int and minimum <= value <= maximum, "invalid serving counter")
    return value


def request_key(item):
    key = item["unit_key"]
    require(re.fullmatch("[0-9a-f]{32}", key) and item["branch"] == "main", "non-opaque request")
    return key, number(item["attempt"], 1)


def gateway_export(blob, pin, job, config):
    require(len(blob) <= 128 * 1024 and hashlib.sha256(blob).hexdigest() == pin, "gateway digest mismatch")
    rows = read_stream(blob)
    require(2 <= len(rows) <= 49, "expected gateway header and 1..48 attempts")
    header = rows[0]
    require(
        header
        == dict(
            schema="gateway-v1",
            job=job,
            engine=config["engine"],
            model=config["model"],
            revision=config["revision"],
            origin=header["origin"],
        )
        and header["origin"] in ("synthetic", "production"),
        "gateway workload mismatch",
    )
    requests = {}
    for row in rows[1:]:
        require(
            set(row)
            == {
                "unit_key",
                "branch",
                "attempt",
                "accepted_ns",
                "finished_ns",
                "output_tokens",
                "result",
                "clock_error_ns",
            },
            "unexpected gateway fields",
        )
        key = request_key(row)
        require(
            key not in requests and row["result"] in ("SATISFIED", "CANCELLED", "ERROR", "TIMED_OUT"),
            "ambiguous gateway outcome",
        )
        begin = number(row["accepted_ns"], 1)
        finish = number(row["finished_ns"], begin)
        requests[key] = (
            begin,
            finish,
            number(row["clock_error_ns"], 1, 1_000_000_000),
            number(row["output_tokens"], 0, (1 << 32) - 1),
            row["result"],
        )
    return header["origin"], requests


def timestamp(stamp):
    require(
        stamp["domain"] == "unix"
        and stamp["raw_ns"] == stamp["normalized_ns"]
        and number(stamp["calibration_epoch"]) == 1,
        "inconsistent serving clock",
    )
    return number(stamp["normalized_ns"], 1)


@dataclass
class Attempt:
    start: int
    outputs: list = field(default_factory=list)
    tokens: int = 0
    batch: tuple = ()
    completed_batch_ns: int = 0
    finish: int = 0
    tpot: bool = False
    result: str = ""

    def output(self, event, at):
        phase = event["workload_phase"]
        require(
            phase["result"] == "SATISFIED"
            and number(phase["token_index"]) == self.tokens
            and self.batch == (phase["batch_id"], number(phase["batch_generation"], 1), at),
            "output is not bound to current batch or token offset",
        )
        require(not self.outputs or at >= timestamp(self.outputs[-1]["stamp"]), "non-monotonic output")
        self.tokens += number(phase["output_tokens"], 1, (1 << 32) - 1)
        self.outputs.append(event)
        self.batch = ()

    def close(self, phase, at, error, gateway):
        begin, finish, skew, tokens, result = gateway
        self.result = phase["result"]
        self.finish = at
        require(
            (phase["phase"] == "CANCEL") == (self.result == "CANCELLED")
            and self.result == result
            and self.tokens == tokens,
            "gateway outcome differs",
        )
        require(
            self.start >= begin - skew - error
            and self.completed_batch_ns <= at <= finish + skew + error
            and (not self.outputs or timestamp(self.outputs[-1]["stamp"]) <= at),
            "gateway clock mismatch",
        )
        require(result != "SATISFIED" or self.outputs, "success without output")


def serving_targets(events, config, gateway):
    from inference import SCHEDULERS

    engine, version = config["engine"], config["engine_version"]
    require((engine, version) in SCHEDULERS, "unqualified scheduler version")
    epoch = number(config["engine_epoch"], 1)
    error = number(config["clock_error_ns"], 1, 1_000_000_000)
    requests, generations, sources, latest = {}, {}, set(), {}
    batch_count = 0
    for event in events:
        if event["provider"] != "etrace-workload":
            continue
        sources.add(event["id"]["source_instance"])
        batch = "batch_membership" in event
        require(batch != ("workload_phase" in event), "ambiguous scheduler payload")
        data = event["batch_membership" if batch else "workload_phase"]
        begin, end = timestamp(event["stamp"]), timestamp(data["end"])
        require(
            len(sources) == 1
            and event["contract_revision"] == 1
            and data["engine_version"] == version
            and number(data["engine_epoch"]) == epoch
            and begin <= end
            and all(number(s["uncertainty_ns"]) == error for s in (event["stamp"], data["end"])),
            "scheduler incarnation or clock changed",
        )
        if batch:
            name, generation = data["batch_id"], number(data["batch_generation"], 1)
            members = data["members"]
            require(
                0 < len(members) <= 256
                and data["phase"] in ("DECODE", "PREFILL", "MIXED")
                and data["result"] == "SATISFIED"
                and generations.get(name, 0) < generation,
                "invalid batch or reused generation",
            )
            generations[name] = generation
            batch_count += 1
            keys = {request_key(member) for member in members}
            require(len(keys) == len(members), "duplicate batch member")
            for key in keys:
                request = requests.get(key)
                require(request and not request.result and request.start <= begin, "inactive batch member")
                # Overlapped scheduling can launch the next batch before this one finishes.
                require(end >= request.completed_batch_ns and not request.tpot, "reordered batch completion")
                request.completed_batch_ns = end
                request.batch = name, generation, end
            continue
        key, phase = request_key(data), data["phase"]
        require(
            key in gateway and data["measurement_scope"] == "server" and data["workload_kind"] == engine,
            "unmatched serving request",
        )
        if phase == "REQUEST":
            previous = latest.get(key[0])
            if previous is not None:
                retired = requests[previous]
                require(
                    retired.result and retired.finish <= begin and previous[1] < key[1],
                    "overlapping or retired attempt",
                )
            require(
                key not in requests and begin == end and data["result"] == "SATISFIED", "duplicate admission"
            )
            requests[key] = Attempt(begin)
            latest[key[0]] = key
            continue
        request = requests.get(key)
        require(request and not request.result and begin >= request.start, "inactive request")
        require(not request.tpot or phase == "FINISH", "phase after TPOT")
        if phase in ("OUTPUT", "FINISH", "CANCEL", "PREEMPT", "REQUEUE"):
            require(begin == end, "expected point event")
        if phase in ("PREEMPT", "REQUEUE"):
            request.batch = ()
        elif phase == "OUTPUT":
            request.output(event, begin)
        elif phase in ("FINISH", "CANCEL"):
            request.close(data, begin, error, gateway[key])
        elif phase == "TPOT":
            require(
                request.tokens > 2
                and number(data["output_tokens"]) == request.tokens
                and data["result"] == gateway[key][-1] == "SATISFIED"
                and begin == timestamp(request.outputs[0]["stamp"])
                and end == timestamp(request.outputs[-1]["stamp"])
                and begin < end,
                "inconsistent TPOT",
            )
            request.tpot = True
        else:
            require(
                phase in ("ADMISSION", "QUEUE", "MODEL_LOAD", "PREFILL", "DECODE")
                and data["result"] == "SATISFIED",
                "unsupported scheduler stage",
            )
    require(requests.keys() == gateway.keys() and all(r.result for r in requests.values()), "unclosed sample")
    cases, ttft = [], []
    for index, request in enumerate(requests.values(), 1):
        if request.result != "SATISFIED":
            continue
        first, last = request.outputs[0], request.outputs[-1]
        ttft.append(timestamp(first["stamp"]) - request.start)
        cases.append((("FIRST_OUTPUT", index), first))
        if first is not last:
            cases.append((("LAST_OUTPUT", index), last))
    require(len(cases) >= 2, "need two distinct outputs for the Query recovery drill")
    return cases, dict(
        requests=len(requests),
        outcomes=Counter(r.result for r in requests.values()),
        server_ttft_ns=distribution(ttft),
        batches=batch_count,
    )


def capture_serving(directory, stem, job, gateway_sha256):
    files, digests = read_trial(directory, stem, job, extra=("gateway.jsonl",))
    config = json.loads(files["result.json"], object_pairs_hook=unique_fields)
    require(
        config["mode"] == "scheduler-v1"
        and config["job"] == job
        and re.fullmatch(r"[a-zA-Z0-9._/-]{1,128}", config["model"])
        and re.fullmatch("[a-f0-9]{40}", config["revision"])
        and set(config["delivery"])
        == {
            "queue_drops",
            "delivery_errors",
            "sender_drops",
            "unsupported",
            "receipt_errors",
            "invalid",
            "hook_errors",
        }
        and all(number(count) == 0 for count in config["delivery"].values()),
        "incomplete serving capture",
    )
    origin, gateway = gateway_export(files["gateway.jsonl"], gateway_sha256, job, config)
    events = read_stream(files["events.jsonl"])
    audit = check_streams(job, events, read_stream(files["receipts.jsonl"]))
    cases, metrics = serving_targets(events, config, gateway)
    # The independent pin anchors a specific file. Authenticating its production origin stays out of band.
    return (
        {None: events},
        dict(
            job=job,
            archive=stem,
            hosts=1,
            files_sha256=digests,
            audit=audit,
            events=len(events),
            bytes=len(files["events.jsonl"]),
            gateway_sha256=gateway_sha256,
            declared_origin=origin,
            engine=config["engine"],
            engine_version=config["engine_version"],
            model=config["model"],
            revision=config["revision"],
            **metrics,
        ),
        cases,
    )
