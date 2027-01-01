# SPDX-License-Identifier: Apache-2.0
"""Channel identity boundaries for virtual projections of NCCL captures."""

import unittest

from inputs import encode
from scale import field, projection
from test_inputs import sample


def marked_pair(rank):
    ready, done = sample(rank)
    done["contract_revision"] = 1
    done["collective"].update(phase_origin="nccl_proxy_callback", outcome="SATISFIED")
    done["resources"].append(
        dict(kind="nccl_kernel_channels", scope=done["host_id"], generation=1,
             opaque_id=field("v1:8000000000000002"), partial=False)
    )
    return ready, done


class ChannelProjection(unittest.TestCase):
    def test_scope_rebound_without_mutating_capture(self):
        source = [marked_pair(rank) for rank in range(2)]
        snapshot = encode(source)
        window = projection(source, 4, 4)
        for rank, done in enumerate(window["events"][1::2]):
            marker = done["resources"][-1]
            self.assertEqual(marker, dict(source[rank % 2][1]["resources"][-1], scope=f"h{rank}"))
        wide = projection(source, 1, 8, wide=True)
        for event in wide["events"][:16]:
            self.assertEqual([r["kind"] for r in event["resources"]], ["collective_group", "process"])
        self.assertEqual(encode(source), snapshot)

    def test_reject_corrupt_marker(self):
        for change in (
            dict(opaque_id="!"),
            dict(opaque_id=field("v1:0000000000000000")),
            dict(opaque_id=field("v1:800000000000000A")),
            dict(opaque_id=field("v2:8000000000000002")),
            dict(scope="other"),
            dict(generation=2),
            dict(generation=True),
            dict(partial=True),
        ):
            with self.subTest(change=change):
                pair = marked_pair(0)
                pair[1]["resources"][-1].update(change)
                with self.assertRaisesRegex(ValueError, "channel marker"):
                    projection([pair, marked_pair(1)], 2, 2)

    def test_reject_ambiguous_or_misplaced_marker_even_on_expansion(self):
        for case in ("duplicate", "ready", "failed", "provider"):
            with self.subTest(case=case):
                ready, done = marked_pair(0)
                if case == "duplicate":
                    done["resources"].append(done["resources"][-1].copy())
                elif case == "ready":
                    ready["resources"].append(done["resources"].pop())
                elif case == "failed":
                    done["collective"]["outcome"] = "FAILED"
                else:
                    done["provider"] = "etrace-cupti"
                with self.assertRaisesRegex(ValueError, "channel marker"):
                    projection([(ready, done), marked_pair(1)], 1, 8, wide=True)


if __name__ == "__main__":
    unittest.main()
