# SPDX-License-Identifier: Apache-2.0
"""Publish independent completion receipts for one dedicated CPU or storage stream."""

import argparse
import base64
import hashlib

from etrace_capabilities import read_document, supports
from etrace_device_coverage import TrustedStallPublisher, _bounds, _id, _integer


def _clock(stamp):
    lower, upper = _bounds({"stamp": stamp})
    if lower < 0 or not _integer(stamp["raw_ns"]):
        raise ValueError("invalid source clock")
    return lower, upper


def _record(event, cpu, host):
    if cpu:
        if event["provider"] != "etrace-linux" or event.get("probe_source") != "sched_base":
            raise ValueError("missing scheduler provenance")
        actor = event["actor"]
        if "execution" in event:
            payload = event["execution"]
            kind = payload["kind"]
            if kind not in ("CPU_EXECUTION", "CPU_RUNNABLE"):
                raise ValueError("unexpected scheduler operation")
        elif event.get("wait", {}).get("completion_relation") == "SCHED_WAKE":
            payload, kind = event["wait"], "SCHED_WAKE"
        elif "lifecycle" in event:
            payload = event["lifecycle"]
            kind = payload["action"]
            if kind not in ("CREATE", "DESTROY") or payload["resource"] != actor:
                raise ValueError("unbound scheduler lifecycle")
        elif "transition" in event:
            payload, kind = event["transition"], "transition"
        else:
            raise ValueError("unsupported scheduler record")
        fields = [kind]
    else:
        if event["provider"] != "etrace-storage":
            raise ValueError("missing storage provenance")
        actor = event["execution_scope"]["process"]
        payload = event["storage_io"]
        if not payload["request_id"]:
            raise ValueError("missing request identity")
        fields = [payload["phase"], payload["request_id"], _integer(payload["attempt"], minimum=1)]
    token = base64.b64decode(actor["opaque_id"], validate=True)
    if (not token or actor["kind"] != ("thread" if cpu else "process") or
            actor.get("partial") or actor["scope"] != host):
        raise ValueError("unstable source identity")
    fields.extend([token, _integer(actor["generation"], minimum=1)])
    start, end = event["stamp"], payload.get("end", event["stamp"])
    if (start["domain"] != end["domain"] or _integer(start["calibration_epoch"]) != _integer(end["calibration_epoch"])
            or _integer(start["raw_ns"]) > _integer(end["raw_ns"]) or _clock(start)[0] > _clock(end)[1]):
        raise ValueError("inconsistent source interval")
    for stamp in (start, end):
        fields.extend([stamp["domain"], _integer(stamp["raw_ns"]), _integer(stamp["calibration_epoch"]),
                       _integer(stamp["normalized_ns"]), _integer(stamp["uncertainty_ns"])])
    return fields, _clock(start)[0], _clock(end)[1]


def _attest(policy, receipt, captured):
    for key in ("host_id", "job_id", "source", "attestor", "activity_class"):
        value = policy[key]
        if value != receipt[key] or not isinstance(value, str) or not 0 < len(value.encode()) <= 256:
            raise ValueError("unregistered source")
    host, job, kind = policy["host_id"], policy["job_id"], policy["activity_class"]
    source, attestor = policy["source"], policy["attestor"]
    epoch = _integer(policy["epoch"], minimum=1)
    count = _integer(receipt["event_count"], minimum=1)
    if (source == attestor or kind not in ("cpu_scheduler", "storage_request") or
            epoch != _integer(receipt["epoch"]) or not isinstance(captured, list) or len(captured) > 50000 or
            receipt["exclusive"] is not True or receipt["sampled"] is not False or _integer(receipt["dropped"]) or
            _integer(receipt["first_seq"]) != 1 or _integer(receipt["last_seq"]) != count or
            "agent_received" in receipt or "agent_persisted" in receipt):
        raise ValueError("incomplete or conflicting coverage receipt")
    opened, closed, watermark = (receipt[name] for name in ("opened", "closed", "watermark"))
    clocks = [opened, watermark, closed]
    if (len({(stamp["domain"], _integer(stamp["calibration_epoch"])) for stamp in clocks}) != 1 or
            _clock(opened)[1] >= _clock(watermark)[0] or _clock(watermark)[1] > _clock(closed)[0] or
            not _integer(opened["raw_ns"]) < _integer(watermark["raw_ns"]) <= _integer(closed["raw_ns"])):
        raise ValueError("unbounded seal interval")
    records = {}
    for event in captured:
        if "gap" in event:
            raise ValueError("loss in captured stream")
        ref = _id(event)
        if ref["source_instance"] != source:
            continue
        seq = ref["sequence"]
        if event["host_id"] != host or event["job_id"] != job or records.setdefault(seq, event) != event:
            raise ValueError("source collision")
    if len(records) != count:
        raise ValueError("count mismatch")
    digest = hashlib.sha256()

    def add(value):
        raw = value if isinstance(value, bytes) else str(value).encode()
        digest.update(str(len(raw)).encode() + b":" + raw)

    for value in ("source-coverage/1", kind, host, job, source, attestor, epoch, count):
        add(value)
    for stamp in clocks:
        add(_integer(stamp["raw_ns"]))
    for i in range(1, count + 1):
        fields, begin, end = _record(records[i], kind == "cpu_scheduler", host)
        if begin < _clock(opened)[1] or end > _clock(watermark)[0]:
            raise ValueError("activity outside coverage interval")
        add(i)
        for value in fields:
            add(value)
    scope = dict(kind=kind, scope=host, generation=epoch, opaque_id=base64.b64encode(source.encode()).decode())
    base = dict(provider="etrace-device-coverage", schema_version=1, contract_revision=1, host_id=host, job_id=job,
                resources=[scope])
    common = dict(source=source, epoch=epoch, classes=[kind], scope=scope, first_seq=1, exclusive=True)
    return [dict(**base, stamp=opened, id=dict(source_instance=attestor, sequence=1),
                 coverage_manifest=dict(**common, close_kind="OPEN")),
            dict(**base, stamp=closed, id=dict(source_instance=attestor, sequence=2),
                 coverage_manifest=dict(**common, close_kind="NATURAL_COMPLETION", last_seq=count,
                                        event_count=count, watermark=watermark, digest=digest.hexdigest()))]


def attest(policy, receipt, captured):
    try:
        return _attest(policy, receipt, captured)
    except (TypeError, KeyError, AttributeError, OverflowError, RecursionError) as error:
        raise ValueError("invalid source coverage evidence") from error


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for option in ("policy", "receipt", "input", "socket"):
        parser.add_argument("--" + option, required=True)
    args = parser.parse_args()
    if not supports(32, args.socket):
        parser.error("coverage manifest support required on the trusted socket")
    seals = attest(read_document(args.policy, 65536), read_document(args.receipt, 65536),
                   read_document(args.input, 32 << 20)["events"])
    with TrustedStallPublisher(args.socket) as publisher:
        publisher.publish(seals)


if __name__ == "__main__":
    main()
