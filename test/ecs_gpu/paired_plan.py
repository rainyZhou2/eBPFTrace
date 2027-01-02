# SPDX-License-Identifier: Apache-2.0
"""Reproducible training block order, with cold starts balanced across restarts."""

import random

from evidence import require

RESTARTS = 4
PAIRS = 12


def schedule(seed=None, restart=None):
    legacy = seed is None and restart is None
    if legacy:
        rng = random.Random(3778)
    else:
        require(
            type(seed) is int and 0 <= seed < 2**64 and type(restart) is int and 0 <= restart < RESTARTS,
            "invalid restart plan",
        )
        rng = random.Random(seed)
        first = [True, False] * (RESTARTS // 2)
        rng.shuffle(first)
    arms = [(True, False), (False, True)] * (PAIRS // 2)
    if legacy:
        rng.shuffle(arms)
        return arms
    # Draw independent permutations, conditioning only the cold-start arm.
    for index in range(restart + 1):
        rng.shuffle(arms)
        if arms[0][0] != first[index]:
            arms = [(b, a) for a, b in arms]
    return arms


def check_schedule(windows, seed, restart, field="traced"):
    planned = schedule(seed, restart)
    require(len(windows) == PAIRS * 2, "incomplete schedule")
    for i, row in enumerate(windows):
        require(
            type(row["pair"]) is int
            and row["pair"] == i // 2
            and row[field] is planned[i // 2][i % 2]
            and type(row.get("schedule_seed")) is type(seed)
            and row.get("schedule_seed") == seed
            and type(row.get("restart")) is type(restart)
            and row.get("restart") == restart,
            "unplanned training order",
        )
