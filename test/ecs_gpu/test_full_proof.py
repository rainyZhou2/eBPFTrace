# SPDX-License-Identifier: Apache-2.0
import base64
from copy import deepcopy
import json
import unittest

from full_proof import verify_trial


def stamp(ns):
    return dict(domain="unix", calibration_epoch=1, raw_ns=ns, normalized_ns=ns)


def resource(kind, name, generation=1):
    return dict(
        kind=kind,
        scope="host",
        generation=generation,
        partial=False,
        opaque_id=base64.b64encode(name.encode()).decode(),
    )


def command(index):
    return resource("cuda_command", f"src:{index}")


def lines(rows):
    return b"\n".join(json.dumps(row).encode() for row in rows)


class FullProofTests(unittest.TestCase):
    def setUp(self):
        gpu = resource("gpu", "device")
        ctx = resource("cuda_context", "src:1")
        streams = [resource("cuda_stream", "src:1:1"), resource("cuda_stream", "src:1:2")]
        records = [resource("cuda_event_record", f"src:1:{i}") for i in range(8)]
        identity = dict(host="host", pid=7, source="dev", device="device", generation=1)
        scope = dict(job_id="gpuab", host_id="host")
        self.events = []
        self.streams = []
        self.markers = []
        self.sample = dict(
            start_ns=90, end_ns=1490, when_ns=1890, pid=7, launch_ns=890, launch_host_ns=85, host_wait_ns=95
        )
        counts = {"src": 0, "dev": 0}

        def add(ns, resources, src="src", **payload):
            counts[src] += 1
            event = dict(
                id=dict(source_instance=src, sequence=counts[src]),
                stamp=stamp(ns),
                schema_version=1,
                provider="etrace-cupti",
                resources=resources,
                **scope,
                **payload,
            )
            self.events.append(event)
            return event

        for i in range(1, 20):
            add(
                100 * i,
                [command(i)],
                actor=resource("thread", "7:7"),
                activity=dict(
                    activity_kind="cuda_api",
                    end=stamp(100 * i + 70),
                    correlation_id=i,
                    predecessors_complete=True,
                ),
            )
        coverage = []
        for j, (i, kind) in enumerate([(2, "H2D"), (5, "D2D"), (9, None), (12, "D2H")]):
            stream = streams[j // 2]
            attrs = [command(i), gpu, ctx, stream]
            name = "cuda_kernel"
            if kind:
                attrs.extend([resource("cuda_memcpy_kind", kind), resource("cuda_memcpy_bytes", "16777216")])
                name = "cuda_memcpy"
            coverage.append([name, 100 * i + 10, 100 * i + 55])
            add(
                100 * i + 10,
                attrs,
                "dev",
                actor=stream,
                activity=dict(
                    activity_kind=name,
                    correlation_id=i,
                    end=stamp(100 * i + 55),
                    stream_sequence=1 + j % 2,
                    predecessors_complete=True,
                ),
            )
            for k in (0, 1):
                marker = add(
                    100 * (i - 1 + 2 * k) + 20,
                    [records[j * 2 + k]],
                    actor=stream,
                    point_predecessors_complete=True,
                    synchronization=dict(
                        action="CUDA_EVENT_COMPLETE", outcome="SATISFIED", stream_prefix=j % 2 + k
                    ),
                )
                self.markers.append(marker)
        self.gate = add(
            710,
            [records[3], streams[1]],
            actor=streams[1],
            point_predecessors_complete=True,
            synchronization=dict(action="CUDA_EVENT_GATE", outcome="SATISFIED", stream_prefix=0),
        )
        for i, k in enumerate((7, 1, 3, 5, 7), 14):
            add(
                100 * i + 10,
                [command(i), records[k]],
                wait=dict(
                    wait_id=f"src:{i}",
                    mode="ALL",
                    outcome="SATISFIED",
                    end=stamp(100 * i + 50),
                    completion_relation="CUDA_EVENT_RECORD",
                    prerequisites=[records[k]],
                ),
            )
        fence = add(
            1910,
            [command(19), ctx],
            activity=dict(activity_kind="cuda_sync", correlation_id=19, end=stamp(1950)),
        )
        for stream in streams:
            add(1960, [], lifecycle=dict(action="DESTROY", resource=stream))
        pulse = dict(source="dev", epoch=1, last_seq=4, event_count=4, dropped=0, invalidated=False)
        self.heartbeat = dict(
            **scope, state="OPEN", observed_ns=1990, devices=[dict(pulse, watermark_ns=1950)]
        )
        add(
            1980,
            [gpu],
            activity=dict(
                activity_kind="coverage_heartbeat", coverage_heartbeat=dict(pulse, watermark=stamp(1950))
            ),
        )
        self.receipt = dict(
            **scope,
            source="dev",
            epoch=1,
            device=gpu,
            physical_device=gpu,
            first_seq=1,
            last_seq=4,
            event_count=4,
            dropped=0,
            sampled=False,
            classes=["compute", "copy", "communication"],
            opened=stamp(50),
            closed=stamp(2000),
            watermark=stamp(1950),
            records=coverage,
            sync_contexts=[dict(event=fence["id"], context=1, completed_ns=1950)],
        )
        for src, count in counts.items():
            for i, n in enumerate((0, count), 1):
                self.streams.append(
                    dict(
                        source=src,
                        host="host",
                        job="gpuab",
                        provider="etrace-cupti",
                        pulse=i,
                        first=int(n > 0),
                        last=n,
                        watermark=n,
                        sent=n,
                        dropped=0,
                        closed=i == 2,
                    )
                )
        self.stats = dict(
            closed=True,
            errors=[],
            shutdown_error=False,
            timing_only=False,
            events=len(self.events),
            control=len(self.streams),
            cupti_dropped=0,
        )
        registration = dict(uuid="device", generation=1, source="dev", epoch=1)
        self.files = {
            "identity.json": json.dumps(identity),
            "map.json": json.dumps(dict(**scope, devices=[registration])),
        }

    def verify(self):
        self.files.update(
            {
                "events.jsonl": lines(reversed(self.events)),
                "streams.jsonl": lines(self.streams),
                "receipt": json.dumps(dict(receipts=[self.receipt])),
                "receipt.heartbeat": json.dumps(self.heartbeat),
                "stats.json": json.dumps(self.stats),
            }
        )
        return verify_trial(self.files, "", [self.sample])

    def test_unordered_full_trial(self):
        self.assertEqual(self.verify()[2]["cuda_kernel"], 1)

    def test_marker_must_follow_its_record_submission(self):
        for index, ns in ((0, 95), (1, 290), (4, 695), (7, 1295)):
            with self.subTest(index=index):
                previous = self.markers[index]["stamp"]
                self.markers[index]["stamp"] = stamp(ns)
                with self.assertRaisesRegex(ValueError, "invalid event marker"):
                    self.verify()
                self.markers[index]["stamp"] = previous

    def test_distinct_markers_cannot_alias_the_same_event(self):
        self.markers[2]["resources"][0] = dict(self.markers[0]["resources"][0], generation=2)
        with self.assertRaisesRegex(ValueError, "event handle"):
            self.verify()

    def test_untrusted_capture(self):
        for target, field, bad in [
            (self.events[0], "gap", {}),
            (self.stats, "timing_only", True),
            (self.stats, "cupti_dropped", 1),
            (self.streams[0], "dropped", 1),
            (self.streams[-1], "watermark", 3),
            (self.events[1]["id"], "sequence", 1),
            (self.receipt, "sampled", True),
            (self.receipt, "watermark", stamp(1949)),
            (self.receipt, "sync_contexts", []),
            (self.receipt, "records", list(reversed(self.receipt["records"]))),
            (self.heartbeat["devices"][0], "invalidated", True),
        ]:
            with self.subTest(field=field):
                previous = deepcopy(target)
                target[field] = bad
                with self.assertRaises(ValueError):
                    self.verify()
                target.clear()
                target.update(previous)

    def test_preserved_counts_with_wrong_links(self):
        kernel = next(e for e in self.events if e.get("activity", {}).get("activity_kind") == "cuda_kernel")
        wait = next(e["wait"] for e in self.events if "wait" in e)
        for target, field, bad in [
            (kernel["activity"], "predecessors_complete", False),
            (kernel["activity"], "stream_sequence", 2),
            (kernel["activity"], "correlation_id", 10),
            (kernel, "resources", [command(10), *kernel["resources"][1:]]),
            (self.gate, "point_predecessors_complete", False),
            (self.gate["synchronization"], "stream_prefix", 1),
            (self.gate, "resources", [dict(self.gate["resources"][0], generation=2), self.gate["actor"]]),
            (wait, "prerequisites", []),
        ]:
            with self.subTest(field=field):
                previous = target[field]
                target[field] = bad
                with self.assertRaises(ValueError):
                    self.verify()
                target[field] = previous
