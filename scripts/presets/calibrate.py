import hashlib
import json
import math
from pathlib import Path

from .catalog import PROFILES, configs, effective_profile, inventory
from .checks import read_local


def canonical_digest(payload):
    raw = json.dumps(payload, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def render_effective_override(
    profile_name,
    tenant,
    job,
    targets,
    cluster="",
    *,
    sample_percent=None,
    event_rate=None,
):
    if profile_name not in PROFILES or profile_name == "doctor":
        raise ValueError("override rendering requires a non-doctor profile")
    overrides = {}
    if sample_percent is not None:
        overrides["sample_percent"] = sample_percent
    if event_rate is not None:
        overrides["event_rate"] = event_rate
    plan = inventory(profile_name, tenant, job, targets, cluster, overrides=overrides or None)
    eff = effective_profile(plan)
    rendered = dict(configs(plan))
    digests = {name: canonical_digest(cfg) for name, cfg in sorted(rendered.items())}
    return dict(
        schema="etrace.calibration-override/v1",
        profile=profile_name,
        effective_sample_percent=eff.sample_percent,
        effective_event_rate=eff.event_rate,
        configs=rendered,
        config_digests=digests,
    )


def _finite_number(val, name, minimum=0.0):
    if type(val) not in (int, float) or not math.isfinite(val) or val < minimum:
        raise ValueError(f"invalid {name}")
    return float(val)


def select_lowest_overhead_profile(
    candidates,
    scope,
    *,
    max_throughput_loss=0.01,
    max_p99_growth=0.03,
    max_edge_recall_drop=0.01,
    max_closure_drop=0.01,
    min_completeness=0.99,
    min_pairs=30,
    max_cpu_cores=0.20,
    max_rss_bytes=256 << 20,
    max_map_bytes=64 << 20,
):
    if not isinstance(scope, dict) or not all(
        isinstance(scope.get(k), str) and scope[k] for k in ("arch", "kernel_family", "workload_class")
    ):
        raise ValueError("calibration scope requires arch, kernel_family, and workload_class")
    if not isinstance(candidates, list) or not candidates:
        raise ValueError("calibration requires at least one candidate profile")

    evaluated = []
    seen_ids = set()
    for row in candidates:
        if not isinstance(row, dict) or not isinstance(row.get("profile_id"), str) or not row["profile_id"]:
            raise ValueError("invalid candidate profile_id")
        pid = row["profile_id"]
        if pid in seen_ids:
            raise ValueError(f"duplicate candidate profile_id: {pid}")
        seen_ids.add(pid)

        sample_pct = row.get("sample_percent")
        event_rate = row.get("events_per_second")
        linux_ev = row.get("linux_events", True)
        pairs = row.get("pairs")
        gaps = row.get("gap_failures", 0)
        if (
            type(sample_pct) is not int
            or not (1 <= sample_pct <= 100)
            or type(event_rate) is not int
            or not (1 <= event_rate <= 100000)
            or type(linux_ev) is not bool
            or type(pairs) is not int
            or pairs < 0
            or type(gaps) is not int
            or gaps < 0
        ):
            raise ValueError(f"invalid candidate dimensions for {pid}")

        t_loss = _finite_number(row.get("u95_throughput_loss"), "u95_throughput_loss", -1.0)
        p99_growth = _finite_number(row.get("u95_p99_growth"), "u95_p99_growth", -1.0)
        edge_drop = _finite_number(row.get("u95_edge_recall_drop"), "u95_edge_recall_drop", -1.0)
        closure_drop = _finite_number(row.get("u95_closure_drop"), "u95_closure_drop", -1.0)
        completeness = _finite_number(row.get("completeness"), "completeness", 0.0)
        cpu = _finite_number(row.get("cpu_cores", 0.0), "cpu_cores", 0.0)
        rss = _finite_number(row.get("rss_bytes", 0), "rss_bytes", 0.0)
        maps = _finite_number(row.get("map_bytes", 0), "map_bytes", 0.0)

        failed = []
        if pairs < min_pairs:
            failed.append("insufficient_pairs")
        if t_loss > max_throughput_loss:
            failed.append("throughput_loss")
        if p99_growth > max_p99_growth:
            failed.append("p99_growth")
        if edge_drop > max_edge_recall_drop:
            failed.append("edge_recall_drop")
        if closure_drop > max_closure_drop:
            failed.append("closure_drop")
        if completeness < min_completeness:
            failed.append("completeness")
        if gaps > 0:
            failed.append("gap_failures")
        if cpu > max_cpu_cores:
            failed.append("cpu_cores")
        if rss > max_rss_bytes:
            failed.append("rss_bytes")
        if maps > max_map_bytes:
            failed.append("map_bytes")

        evaluated.append(
            dict(
                profile_id=pid,
                sample_percent=sample_pct,
                events_per_second=event_rate,
                linux_events=linux_ev,
                pairs=pairs,
                u95_throughput_loss=t_loss,
                u95_p99_growth=p99_growth,
                u95_edge_recall_drop=edge_drop,
                u95_closure_drop=closure_drop,
                completeness=completeness,
                gap_failures=gaps,
                passed=not failed,
                failed_gates=failed,
            )
        )

    evaluated.sort(
        key=lambda c: (
            c["sample_percent"],
            c["events_per_second"],
            c["linux_events"],
            c["u95_throughput_loss"],
            c["profile_id"],
        )
    )
    passing = [c for c in evaluated if c["passed"]]
    selected = passing[0]["profile_id"] if passing else None
    body = dict(
        schema="etrace.profile-calibration/v1",
        status="SELECTED" if selected is not None else "ON_DEMAND_ONLY",
        selected_profile=selected,
        scope=dict(
            arch=scope["arch"],
            kernel_family=scope["kernel_family"],
            workload_class=scope["workload_class"],
        ),
        gates=dict(
            min_pairs=min_pairs,
            max_throughput_loss=max_throughput_loss,
            max_p99_growth=max_p99_growth,
            max_edge_recall_drop=max_edge_recall_drop,
            max_closure_drop=max_closure_drop,
            min_completeness=min_completeness,
            max_cpu_cores=max_cpu_cores,
            max_rss_bytes=max_rss_bytes,
            max_map_bytes=max_map_bytes,
        ),
        candidates=evaluated,
    )
    body["selection_digest"] = canonical_digest(body)
    return body


def run_cli(args):
    candidates = read_local(args.candidates)
    scope = read_local(args.scope)
    verdict = select_lowest_overhead_profile(candidates, scope)
    text = json.dumps(verdict, indent=2, sort_keys=True) + "\n"
    if args.out is not None:
        out = Path(args.out)
        if out.exists() or out.is_symlink():
            raise ValueError("calibration output file already exists")
        out.write_text(text)
    else:
        print(text, end="")
    return 0
