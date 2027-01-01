"""Render measured paired effects and the host fault timeline from reviewed results."""

import argparse
import csv
from html import escape
import json
from pathlib import Path
import statistics


def frame(title, subtitle, body, height):
    return f"""<svg xmlns="http://www.w3.org/2000/svg" width="940" height="{height}" viewBox="0 0 940 {height}">
<title>{escape(title)}</title><rect width="100%" height="100%" fill="#f7fafc"/>
<g fill="#163247" font-family="system-ui, sans-serif" font-size="13">
<text x="28" y="34" font-size="21" font-weight="600">{escape(title)}</text>
<text x="28" y="59">{escape(subtitle)}</text>
{"".join(body)}
</g></svg>
"""


def render_pairs(folder):
    with (folder / "arms.csv").open() as fp:
        pairs = {}
        for row in csv.DictReader(fp):
            pairs.setdefault(int(row["pair"]), {})[row["mode"]] = row
    if not pairs or any(set(p) != {"off", "standard"} for p in pairs.values()):
        raise ValueError("chart requires only paired standard measurements")
    summary = json.loads((folder / "summary.json").read_text())["standard"]
    n = len(pairs)
    body = []
    for j, (key, signed, name, unit) in enumerate(
        [
            ("rounds_s", "throughput_loss", "Throughput loss", "rounds/s"),
            ("p99_ms", "p99_growth", "P99 latency growth", "ms"),
        ]
    ):
        data = [(float(p["off"][key]), float(p["standard"][key])) for p in pairs.values()]
        changes = [(1 - traced / control) * (100 if j == 0 else -100) for control, traced in data]
        if abs(statistics.mean(changes) / 100 - summary[signed]["mean"]) > 1e-10:
            raise ValueError("chart disagrees with summary")
        y0 = 195 + 250 * j
        bound = max(1.25, max(map(abs, changes)) * 1.1)

        def y(value):
            return y0 - value * 82 / bound

        ci = [f"{100 * v:+.3f}%" for v in summary[signed]["ci95"]]
        body.append(f'<text x="28" y="{y0 - 101}" font-size="16" font-weight="600">{name}</text>')
        body.append(
            f'<text x="290" y="{y0 - 101}">Mean {statistics.mean(changes):+.3f}%   ·   '
            f"95% CI [{ci[0]}, {ci[1]}]   ·   {summary[signed]['status']}</text>"
        )
        for threshold in (-bound, 0, 1, bound):
            color = "#bc4f38" if threshold == 1 else "#90a7bb"
            body.append(
                f'<path d="M110 {y(threshold)}H904" stroke="{color}" stroke-dasharray="4 4"/>'
                f'<text x="97" y="{y(threshold) + 4}" text-anchor="end">{threshold:+.2f}%</text>'
            )
        for i, effect in enumerate(changes):
            x = 110 + (i + 0.5) * 794 / n
            color = "#ab402c" if effect > 1 else "#176d84"
            body.append(
                f'<path d="M{x} {y0}V{y(effect)}" stroke="{color}" stroke-width="2"/>'
                f'<circle cx="{x}" cy="{y(effect)}" r="3.5" fill="{color}">'
                f"<title>Pair {i + 1}. Off {data[i][0]:.3f}, standard {data[i][1]:.3f} {unit}"
                f"</title></circle>"
            )
            if i % 5 == 0 or i + 1 == n:
                body.append(f'<text x="{x}" y="{y0 + 103}" text-anchor="middle">{i + 1}</text>')
    return frame(
        "Resident Agent overhead · lockchain",
        f"{n} independent launch pairs, ordered by execution. "
        "Positive values are regressions. Red dashed line marks 1%.",
        body,
        575,
    )


def render_timeline(folder):
    rows = json.loads((folder / "timeline.json").read_text())
    start = min(row["start_ns"] for row in rows)
    span = max(row["end_ns"] for row in rows) - start
    body = []
    for i, row in enumerate(rows):
        x = 308 + (row["start_ns"] - start) * 484 / span
        width = max(1, row["duration_ns"] * 484 / span)
        y = 90 + 26 * i
        name = escape(row["name"].replace("_", " "))
        if "worker_limit" in row:
            name += f" × {row['worker_limit']}"
        ms = row["duration_ns"] / 1e6
        body.append(
            f'<text x="28" y="{y}">{name}</text><rect x="{x}" y="{y - 11}" '
            f'width="{width}" height="12" rx="2" fill="#176d84"/>'
            f'<text x="900" y="{y}" text-anchor="end">{ms:.3f} ms</text>'
        )
    return frame(
        "Host experiment · target timeline",
        f"PID {rows[0]['pid']}, elapsed {span / 1e6:.1f} ms. "
        "Measured phases, including recovery. Subpixel durations have a one-pixel minimum.",
        body,
        108 + len(rows) * 26,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pairs", type=Path)
    parser.add_argument("--faults", type=Path)
    args = parser.parse_args()
    if args.pairs:
        (args.pairs / "overhead.svg").write_text(render_pairs(args.pairs))
    if args.faults:
        (args.faults / "timeline.svg").write_text(render_timeline(args.faults))
