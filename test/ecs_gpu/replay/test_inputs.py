"""Self-contained checks for the replay fixture reader and virtual membership mapping."""

import io
from pathlib import Path
import tarfile
import tempfile
import unittest

from inputs import capture, encode, identity, targets
from scale import field, projection, seed_events


def sample(rank):
    host = f"host-{rank}"
    group = "original"
    for sequence, phase in enumerate(("DEVICE_READY", "DEVICE_COMPLETE"), 1):
        device = dict(kind="gpu", generation=1, opaque_id=field(str(rank)), scope=host)
        collective = dict(
            group_uuid=group,
            rank=rank,
            members=[0, 1],
            phase=phase,
            sequence=1,
            operation={"name": "AllReduce"},
            membership_epoch=1,
            device=device,
        )
        refs = [dict(kind="collective_group", generation=1, opaque_id=field(group), scope="job")]
        yield dict(
            host_id=host,
            job_id="job",
            provider="etrace-nccl",
            resources=refs,
            collective=collective,
            stamp={"normalized_ns": 100 + sequence, "uncertainty_ns": 5},
            id=dict(source_instance=f"source-{rank}", sequence=sequence),
        )


class Inputs(unittest.TestCase):
    def setUp(self):
        work = tempfile.TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.root = Path(work.name)
        for rank in range(2):
            self.archive(rank, list(sample(rank)))

    def archive(self, rank, events, alias=False):
        with tarfile.open(self.root / f"job-{rank}.tgz", "w:gz") as tar:
            data = b"\n".join(map(encode, events))
            info = tarfile.TarInfo(f"job/{rank}/events.jsonl")
            if alias:
                info.type = tarfile.SYMTYPE
                info.linkname = "/untrusted"
                tar.addfile(info)
            else:
                info.size = len(data)
                tar.addfile(info, io.BytesIO(data))

    def test_projection_preserves_original_and_expands_bound_membership(self):
        sources, metadata = capture(self.root, "job")
        before = encode(sources)
        self.assertEqual((metadata["hosts"], metadata["ranks"], metadata["events"]), (2, 2, 4))
        key, seed = seed_events(sources)
        self.assertEqual(key, ("AllReduce", 1))
        window = projection(seed, 64, 512, True)
        self.assertEqual(before, encode(sources))
        self.assertEqual((window["begin_ns"], window["end_ns"]), (95, 108))
        chunks = [e["group_membership"] for e in window["events"] if "group_membership" in e]
        self.assertTrue(len(chunks) >= 2)
        self.assertEqual(len({identity(e) for e in window["events"]}), 1024 + len(chunks))
        devices = [b["device"] for c in chunks for b in c["mappings"]]
        self.assertEqual(len({d["scope"] for d in devices}), 64)
        self.assertEqual(len({d["opaque_id"] for d in devices}), 512)
        self.assertEqual(window["events"][0]["collective"]["membership_ref"], chunks[0]["digest"])

    def test_wrong_host_fails(self):
        events = list(sample(1))
        for event in events:
            event["host_id"] = "host-0"
        self.archive(1, events)
        with self.assertRaisesRegex(ValueError, "host ownership"):
            capture(self.root, "job")

    def test_no_follow_archive_symlinks(self):
        self.archive(0, [], True)
        with self.assertRaisesRegex(ValueError, "type or size"):
            capture(self.root, "job")

    def test_duplicate_and_incomplete_sources_fail(self):
        events = list(sample(1))
        self.archive(1, events + events)
        with self.assertRaisesRegex(ValueError, "duplicate event"):
            capture(self.root, "job")
        events[0]["collective"]["members"] = [0]
        self.archive(1, events)
        with self.assertRaisesRegex(ValueError, "membership"):
            capture(self.root, "job")

    def test_ambiguous_and_unsafe_target_rejected(self):
        events = list(sample(1))
        with self.assertRaisesRegex(ValueError, "ambiguous"):
            targets(events + events)
        events[1]["collective"]["operation"]["name"] = "../bad"
        with self.assertRaisesRegex(ValueError, "invalid operation"):
            targets(events)
        for malformed in ("../bad", "job*", "."):
            with self.assertRaisesRegex(ValueError, "invalid job"):
                capture(self.root, malformed)

    def test_unknown_identity_not_relabelled(self):
        sources, _ = capture(self.root, "job")
        _, seed = seed_events(sources)
        seed[0][0]["resources"].append(dict(kind="other"))
        with self.assertRaisesRegex(ValueError, "unmapped identity"):
            projection(seed, 2, 2)


if __name__ == "__main__":
    unittest.main()
