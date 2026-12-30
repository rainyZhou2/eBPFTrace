"""Read isolated per-rank Chrome traces and check observed GPU overlap and completion order."""
import argparse
from decimal import Decimal
import hashlib
import json
from pathlib import Path


def nanoseconds(micros):
    if type(micros) not in (int, Decimal) or not 0 <= micros < 2**63 // 1000:
        raise ValueError("invalid trace timestamp")
    value = micros * 1000
    if value != int(value):
        raise ValueError("timestamp finer than one nanosecond")
    return int(value)


def replay(trace):
    operations = {}
    for event in trace["traceEvents"]:
        if event.get("ph") != "X" or event.get("cat") != "kernel":
            continue
        name = event["name"].lower()
        if "nccl" in name and "allreduce" in name:
            kind = "all_reduce"
        elif "gemm" in name and "nccl" not in name:
            kind = "gemm"
        else:
            raise ValueError("unexpected kernel in isolated window")
        args = event["args"]
        device, stream = args["device"], args["stream"]
        start, duration = nanoseconds(event["ts"]), nanoseconds(event["dur"])
        if (kind in operations or duration == 0 or type(device) is not int or type(stream) is not int
                or min(device, stream) < 0 or start + duration >= 2**63):
            raise ValueError("ambiguous operation or invalid device interval")
        operations[kind] = (device, stream, start, start + duration)
    if len(operations) != 2:
        raise ValueError("missing GPU activity")
    device, a_stream, a_start, a_end = operations["all_reduce"]
    peer, b_stream, b_start, b_end = operations["gemm"]
    if device != peer:
        raise ValueError("mixed devices")
    overlap = max(0, min(a_end, b_end) - max(a_start, b_start))
    if a_stream == b_stream:
        if a_end > b_start:
            raise ValueError("expected serial AllReduce then GEMM")
        observed = "serial"
    elif not overlap or a_end == b_end:
        raise ValueError("missing overlap or ambiguous completion")
    else:
        observed = "gemm_last" if b_end > a_end else "all_reduce_last"
    return dict(observed=observed, overlap_ns=overlap, all_reduce_ns=a_end-a_start, gemm_ns=b_end-b_start,
                exposed_wait_ns=None, recoverable_ns=None)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("gemm_last", type=Path)
    parser.add_argument("all_reduce_last", type=Path)
    parser.add_argument("serial", type=Path)
    args = parser.parse_args()
    results = {}
    for expected, path in vars(args).items():
        try:
            if path.is_symlink() or not path.is_file() or path.stat().st_size > 64 << 20:
                raise ValueError("missing or oversized trace")
            raw = path.read_bytes()
            result = replay(json.loads(raw, parse_float=Decimal))
            results[expected] = dict(**result, sha256=hashlib.sha256(raw).hexdigest(),
                                     status="PASS" if result["observed"] == expected else "FAIL")
        except (OSError, TypeError, AttributeError, KeyError, ValueError, RecursionError) as error:
            results[expected] = dict(status="MISSING", reason=str(error))
    print(json.dumps(dict(timelines=results, release_eligible=False)))
    states = {item["status"] for item in results.values()}
    return 1 if "FAIL" in states else 77 if "MISSING" in states else 0


if __name__ == "__main__":
    raise SystemExit(main())
