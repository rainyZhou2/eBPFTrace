# Python analysis client

Python 3.9+ and an installed `libetrace_analyze.so.1` are required. The package contains no capture code. Build a wheel with the existing setuptools toolchain or install the source distribution directly.

```sh
python3 -m pip install --no-build-isolation --no-deps .
export LD_LIBRARY_PATH=/opt/etrace/lib
export ETRACE_TEST_ARCHIVE=/absolute/path/to/test/toolkit/golden/wait.etrace
export ETRACE_TEST_CLI=/opt/etrace/bin/etrace
python3 -B -m unittest discover -s tests
```

```python
from etrace_analyze import Analyzer

with Analyzer(max_inflight=2) as analyzer:
    report = analyzer.analyze_file("incident.etrace", mode="exact", timeout_ms=5000)
    print(report.status, report.provenance_verified, report.missing_evidence)
    for claim in report.claims:
        print(claim.grade, claim.evidence_refs)
    if report.metrics.get("thread_blocked_ns") is not None:
        print(report.metrics["thread_blocked_ns"])
```

Pass an absolute `library` path to select a specific trusted installation. The defaults are 4 GiB for archives, 8 MiB for results and 30 s per request. The library enforces per-window limits. `analyze_bytes` accepts immutable bytes. `analyze_fd` borrows a readable regular-file descriptor and leaves its offset unchanged. Select `input_kind="window_pb"` or `"impact_pb"` for raw binary windows. For derived archives, pass `mode="derive"` with an optional `target={"source_instance": "a-offcpu", "sequence": "1"}`. Exact replay supports a zero-based `window` index.

An optional `cancel=threading.Event()` can be set from another thread. Native calls release the GIL. Cancellation is cooperative and the watcher exits before request release. Close waits for in-flight native calls and is idempotent. Create a fresh analyzer after fork. Keep the original JSON through `report.raw`. Missing measurements stay `None`. Always check partial status, limitations and provenance, including for requests that returned without `AnalysisError`.
