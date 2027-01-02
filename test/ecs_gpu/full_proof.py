# SPDX-License-Identifier: Apache-2.0
"""Audit full CUPTI trials against gpu.workload and the sealed per-host manifests."""

import argparse
import base64
from collections import Counter, defaultdict
import json
from pathlib import Path
import re

from evidence import archive, receipt_audit, require
from metrics import verify_gpu_samples, verify_gpu_steps


def resource(event, kind):
    matches = [v for v in event["resources"] if v["kind"] == kind]
    require(len(matches) == 1, "missing or duplicate " + kind)
    value = matches[0]
    require(
        value["scope"] == event["host_id"] and value["generation"] > 0 and value["partial"] is False,
        "incomplete " + kind,
    )
    return value


def decoded(value):
    return base64.b64decode(value["opaque_id"], validate=True).decode()


def stamp(value):
    require(
        value["domain"] == "unix"
        and value["calibration_epoch"] == 1
        and value["normalized_ns"] == value["raw_ns"] > 0,
        "invalid CUPTI clock",
    )
    return value["raw_ns"]


def start(event):
    return stamp(event["stamp"])


def end(event):
    return stamp((event["wait"] if "wait" in event else event["activity"])["end"])


def check_streams(events, receipts, stats, identity, *, job="gpuab"):
    audit = receipt_audit(events, receipts)
    require(
        stats["closed"] is True
        and stats["timing_only"] is False
        and stats["shutdown_error"] is False
        and stats["errors"] == []
        and stats["cupti_dropped"] == 0
        and stats["control"] == len(receipts)
        and stats["events"] == len(events)
        and audit["streams"] == 2
        and not (audit["gap_events"] or audit["receipt_mismatches"] or audit["receipt_drops"]),
        "capture or stream loss",
    )
    sequences = defaultdict(int)
    pulses = defaultdict(int)
    closed = set()
    for row in receipts:
        src = row["source"]
        pulses[src] += 1
        require(
            row["provider"] == "etrace-cupti"
            and row["host"] == identity["host"]
            and row["job"] == job
            and src not in closed
            and row["pulse"] == pulses[src]
            and row["dropped"] == 0
            and sequences[src] <= row["last"] == row["watermark"] == row["sent"]
            and row["first"] == int(row["last"] > 0)
            and (pulses[src] > 1 or (not row["closed"] and row["last"] == 0)),
            "invalid stream pulse",
        )
        sequences[src] = row["last"]
        if row["closed"]:
            closed.add(src)
    require(closed == pulses.keys() and identity["source"] in closed, "missing device stream")
    return (closed - {identity["source"]}).pop()


def check_coverage(receipt, heartbeat, pulses, devices, fence, identity, *, job="gpuab"):
    device = resource(devices[0], "gpu")
    context = resource(fence, "cuda_context")
    source = identity["source"]
    count = len(devices)
    watermark = end(fence)
    context_id = int(decoded(context).rsplit(":", 1)[1])
    require(
        receipt["host_id"] == heartbeat["host_id"] == identity["host"]
        and receipt["job_id"] == heartbeat["job_id"] == job
        and receipt["epoch"] == device["generation"] == 1
        and receipt["device"] == receipt["physical_device"] == device
        and decoded(device) == identity["device"]
        and receipt["source"] == source
        and receipt["sampled"] is False
        and receipt["dropped"] == 0
        and set(receipt["classes"]) == {"compute", "copy", "communication"}
        and receipt["first_seq"] == 1
        and receipt["last_seq"] == receipt["event_count"] == count,
        "incomplete coverage receipt",
    )
    require(
        stamp(receipt["opened"]) <= min(map(start, devices))
        and max(map(end, devices))
        <= watermark
        == stamp(receipt["watermark"])
        <= heartbeat["observed_ns"]
        <= stamp(receipt["closed"])
        and receipt["sync_contexts"] == [dict(context=context_id, completed_ns=watermark, event=fence["id"])],
        "missing context-wide fence",
    )
    records = [
        [e["activity"]["activity_kind"], start(e), end(e)]
        for e in sorted(devices, key=lambda e: e["id"]["sequence"])
    ]
    require(
        receipt["records"] == records
        and all(resource(e, "gpu") == device and resource(e, "cuda_context") == context for e in devices),
        "coverage activity mismatch",
    )
    require(pulses, "missing coverage heartbeat")
    last = 0
    for event in sorted(pulses, key=lambda e: e["id"]["sequence"]):
        pulse = event["activity"]["coverage_heartbeat"]
        require(
            pulse["source"] == source
            and pulse["epoch"] == 1
            and pulse["dropped"] == 0
            and pulse["invalidated"] is False
            and resource(event, "gpu") == device
            and last <= pulse["event_count"] == pulse["last_seq"] <= count,
            "invalid coverage pulse",
        )
        last = pulse["last_seq"]
    require(
        last == count
        and pulse.get("watermark") == receipt["watermark"]
        and heartbeat["state"] == "OPEN"
        and heartbeat["devices"]
        == [
            dict(
                source=source,
                epoch=1,
                dropped=0,
                invalidated=False,
                last_seq=count,
                event_count=count,
                watermark_ns=watermark,
            )
        ],
        "incomplete final heartbeat",
    )


def check_command(event, api):
    command = resource(api, "cuda_command")
    require(
        resource(event, "cuda_command") == command and start(api) <= start(event) < end(event),
        "missing API join",
    )
    if "wait" in event:
        require(event["wait"]["wait_id"] == decoded(command), "wait correlation")
    else:
        require(
            event["activity"]["correlation_id"] == api["activity"]["correlation_id"], "activity correlation"
        )


def check_apis(apis, identity, source):
    seen = set()
    last = 0
    for api in apis:
        activity = api["activity"]
        cid = activity["correlation_id"]
        actor = api["actor"]
        require(
            cid > 0
            and cid not in seen
            and activity.get("predecessors_complete") is True
            and decoded(resource(api, "cuda_command")) == f"{source}:{cid}"
            and actor["kind"] == "thread"
            and actor["scope"] == identity["host"]
            and decoded(actor) == f"{identity['pid']}:{identity['pid']}"
            and actor["generation"] == identity["generation"]
            and actor["partial"] is False
            and last <= start(api) < end(api),
            "ambiguous or incomplete CUDA API",
        )
        seen.add(cid)
        last = end(api)


def check_graph(groups, samples, identity, source):
    devices = sorted(groups["cuda_memcpy"] + groups["cuda_kernel"], key=start)
    verify_gpu_steps(devices, samples)
    apis = sorted(groups["cuda_api"], key=start)
    marks = sorted(groups["CUDA_EVENT_COMPLETE"], key=start)
    gates = sorted(groups["CUDA_EVENT_GATE"], key=start)
    syncs = sorted(groups["cuda_sync"] + groups["wait"], key=start)
    n = len(samples)
    # Each step submits eight markers, four operations and a gate. One host
    # fence and four timing reads follow. The final device fence closes coverage.
    require(
        len(apis) == 18 * n + 1 and len(marks) == 8 * n and len(gates) == n and len(syncs) == 5 * n + 1,
        "missing CUDA submissions or synchronization",
    )
    check_apis(apis, identity, source)
    streams = [resource(devices[j], "cuda_stream") for j in (0, 2)]
    context = decoded(resource(devices[0], "cuda_context"))
    require(
        streams[0] != streams[1]
        and context.startswith(source + ":")
        and all(decoded(v).startswith(context + ":") for v in streams),
        "foreign stream",
    )
    event_ids = set()
    handles = None
    for i, sample in enumerate(samples):
        calls = apis[18 * i : 18 * i + 18]
        markers = marks[8 * i : 8 * i + 8]
        step_handles = []
        require(
            sample["pid"] == identity["pid"]
            and sample["start_ns"] <= start(calls[0])
            and sample["start_ns"] <= start(markers[0]) <= start(markers[-1]) <= sample["end_ns"]
            and sample["launch_ns"]
            <= start(calls[8])
            < end(calls[8])
            <= sample["launch_ns"] + sample["launch_host_ns"]
            and sample["end_ns"] - sample["host_wait_ns"] <= start(calls[13])
            and end(calls[13]) <= sample["end_ns"] <= start(calls[14])
            and end(calls[-1]) <= sample["when_ns"],
            "API outside step",
        )
        for j, offset in enumerate((1, 4, 8, 11)):
            op = devices[4 * i + j]
            check_command(op, calls[offset])
            stream = streams[j // 2]
            seq = 2 * i + j % 2 + 1
            # Odd steps drain the second stream before the next kernel.
            if i > 0 and i % 2 == 0 and j == 2:
                for event in (op, markers[4]):
                    drained = resource(event, "cuda_stream_drained")
                    require(
                        decoded(drained) == str(seq - 1) and drained["generation"] == stream["generation"],
                        "missing synchronized stream prefix",
                    )
            require(
                op["activity"].get("predecessors_complete") is True
                and op["activity"].get("stream_sequence") == seq
                and op["actor"] == resource(op, "cuda_stream") == stream
                and start(markers[2 * j]) <= start(op) < end(op) <= start(markers[2 * j + 1]),
                "incomplete operation predecessors or timing markers",
            )
            for k, record_api in enumerate((calls[offset - 1], calls[offset + 1])):
                marker = markers[2 * j + k]
                record = resource(marker, "cuda_event_record")
                key = decoded(record), record["generation"]
                require(
                    marker["actor"] == stream
                    and start(record_api) <= start(marker)
                    and key not in event_ids
                    and key[0].startswith(context + ":")
                    and marker["synchronization"].get("stream_prefix", 0) == seq - 1 + k,
                    "invalid event marker",
                )
                event_ids.add(key)
                step_handles.append(key[0])
        # The workload allocates four event pairs once and re-records them in the same order.
        if handles is None:
            require(len(set(step_handles)) == 8, "aliased event handles")
            handles = step_handles
        else:
            require(step_handles == handles, "event handle order changed")
        gate = gates[i]
        require(
            gate["actor"] == resource(gate, "cuda_stream") == streams[1]
            and gate["synchronization"].get("stream_prefix") == 2 * i
            and resource(gate, "cuda_event_record") == resource(markers[3], "cuda_event_record")
            and start(calls[6]) <= start(gate) <= end(calls[6]),
            "wrong D2D to kernel dependency",
        )
        for j, marker_id in enumerate((7, 1, 3, 5, 7)):
            sync = syncs[5 * i + j]
            api = calls[13 + j]
            check_command(sync, api)
            require(start(markers[marker_id]) <= end(sync) <= end(api), "invalid synchronization time")
            if not j and i % 2:
                require(
                    "activity" in sync and sync["actor"] == resource(sync, "cuda_stream") == streams[1],
                    "missing stream synchronization",
                )
            else:
                record = resource(markers[marker_id], "cuda_event_record")
                wait = sync.get("wait", {})
                require(
                    wait.get("outcome") == "SATISFIED"
                    and wait["mode"] == "ALL"
                    and wait["completion_relation"] == "CUDA_EVENT_RECORD"
                    and wait["prerequisites"] == [record]
                    and resource(sync, "cuda_event_record") == record,
                    "wrong event prerequisite",
                )
    fence = syncs[-1]
    check_command(fence, apis[-1])
    require(
        "activity" in fence and end(fence) <= end(apis[-1]) and start(apis[-1]) >= samples[-1]["when_ns"],
        "missing final device synchronization",
    )
    for stream in streams:
        require(
            any(
                event["lifecycle"] == dict(action="DESTROY", resource=stream) and start(event) >= end(fence)
                for event in groups["lifecycle"]
            ),
            "missing stream teardown",
        )
    return devices, fence


def verify_trial(files, prefix, samples):
    def rows(name):
        return [json.loads(x) for x in files[prefix + name + ".jsonl"].splitlines()]

    events = rows("events")
    identity = json.loads(files[prefix + "identity.json"])
    registration = dict(uuid=identity["device"], generation=1, source=identity["source"], epoch=1)
    require(
        json.loads(files[prefix + "map.json"])
        == dict(job_id="gpuab", host_id=identity["host"], devices=[registration]),
        "device registration mismatch",
    )
    source = check_streams(events, rows("streams"), json.loads(files[prefix + "stats.json"]), identity)
    groups = defaultdict(list)
    for event in events:
        require(
            event["job_id"] == "gpuab"
            and event["host_id"] == identity["host"]
            and event["provider"] == "etrace-cupti"
            and event["schema_version"] == 1
            and not any(r["kind"] == "cuda_capture_mode" for r in event.get("resources", [])),
            "foreign or timing-only fact",
        )
        (payload,) = set(event).intersection(("activity", "wait", "synchronization", "lifecycle"))
        kind = payload
        if payload == "activity":
            kind = event[payload]["activity_kind"]
            require(
                kind in ("cuda_api", "cuda_sync", "cuda_memcpy", "cuda_kernel", "coverage_heartbeat"),
                "unexpected CUDA activity",
            )
        elif payload == "synchronization":
            kind = event[payload]["action"]
            require(
                kind in ("CUDA_EVENT_COMPLETE", "CUDA_EVENT_GATE")
                and event[payload]["outcome"] == "SATISFIED"
                and event.get("point_predecessors_complete") is True,
                "incomplete point predecessors",
            )
        expected = identity["source"] if kind in ("cuda_memcpy", "cuda_kernel") else source
        require(event["id"]["source_instance"] == expected, "misattributed event")
        groups[kind].append(event)
    devices, fence = check_graph(groups, samples, identity, source)
    (receipt,) = json.loads(files[prefix + "receipt"])["receipts"]
    check_coverage(
        receipt,
        json.loads(files[prefix + "receipt.heartbeat"]),
        groups["coverage_heartbeat"],
        devices,
        fence,
        identity,
    )
    return identity, source, Counter({k: len(v) for k, v in groups.items()})


def report(directory, job, index):
    require(re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}", job), "invalid job")
    return check_capture(archive(directory, job, index), index)


def check_capture(files, index):
    schedule = json.loads(files["schedule.json"])
    require(Counter(map(tuple, schedule)) == {("trace", "control"): 6, ("control", "trace"): 6}, "schedule")
    totals = Counter()
    sources, hosts, devices = set(), set(), set()
    outputs = set()
    stress = ["control", "runqueue", "shared", "peer", "distant", "control"]
    for i, arms in enumerate(schedule + [stress]):
        for j, mode in enumerate(arms):
            prefix = f"{i}-{j}-{mode}/trial/"
            traced = mode == "trace" or i == len(schedule)
            samples = [json.loads(x) for x in files[prefix + "steps.jsonl"].splitlines()]
            verify_gpu_samples(samples, "trace" if traced else "control")
            require(
                all(0 < row["value"] <= 1.001 and row["slow"] is False for row in samples), "wrong workload"
            )
            outputs.add(tuple(row["value"] for row in samples))
            if not traced:
                require(
                    not any(
                        prefix + name in files
                        for name in ("events.jsonl", "receipt", "stats.json", "reference.jsonl")
                    )
                    and not files[prefix + "session.log"],
                    "instrumented baseline",
                )
                continue
            try:
                identity, source, counts = verify_trial(files, prefix, samples)
            except (ValueError, KeyError, TypeError, IndexError) as err:
                raise ValueError(f"host {index} {prefix} failed: {err}") from err
            require(source not in sources, "duplicate session")
            sources.add(source)
            hosts.add(identity["host"])
            devices.add(identity["device"])
            totals.update(counts)
    require(len(hosts) == len(devices) == 1, "changed host or GPU")
    require(len(outputs) == 1, "inconsistent workload outputs")
    return dict(index=index, host=hosts.pop(), device=devices.pop(), sessions=len(sources), events=totals)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("job")
    parser.add_argument("host", type=int, choices=(0, 1), nargs="?")
    args = parser.parse_args()
    indices = (0, 1) if args.host is None else (args.host,)
    reports = [report(args.directory, args.job, i) for i in indices]
    for field in ("host", "device"):
        require(len({r[field] for r in reports}) == len(indices), "repeated " + field)
    print(json.dumps(dict(job=args.job, hosts=reports), indent=2))
