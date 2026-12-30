# Local capture client

Install this directory on Linux with `python -m pip install .`. The control client uses only the standard library. It never starts an agent or attaches probes on its own. Grant the caller's UID access to a private control socket. Configure the expected agent UID through a trusted source. The client checks that UID against both the socket owner and the kernel peer credentials. A client is bound to one job and one process generation. Create a new client after fork or agent restart.

```python
import time
from etrace_capture import CaptureClient
from etrace_analyze import Analyzer

client = CaptureClient("/run/etrace/train-42.1/control.sock", job="train-42.1", agent_uid=0)
incident = client.snapshot(request_id="incident-823", before_ms=120000, after_ms=15000)
deadline = time.monotonic() + 45
while time.monotonic() < deadline:
    archive = client.read_result(incident["incident_id"])
    if archive is not None:
        with archive, Analyzer() as analyzer:
            result = analyzer.analyze_fd(archive.fileno())
            print(result.status, result.missing_evidence)
        break
    time.sleep(0.5)
else:
    raise TimeoutError("snapshot still pending")
```

The analysis library in the example is a separate optional installation. Use `get_capabilities()` to inspect the effective local policy and `get_status(incident_id)` for progress. `start_capture(request_id=..., ttl_ms=..., events_per_second=...)` pins a bounded baseline capture within that policy. Retry a timed-out write with the same request ID and fields. Use `cancel(incident_id, request_id=...)` to stop that pin. Cancellation does not delete published files. `read_result` returns a caller-owned, read-only file for the requested revision (default 1), or `None` while pending. The file is rejected if its size exceeds the configured cap (default 4 GiB). Run the analysis reader to verify the archive before consuming its contents. Control errors include the agent's numeric rejection code.

Protocol 1.1 advertises baseline_budget and the read-index and confirm-cancel features. Optional start_capture budget ceilings must cover the approved baseline. Deeper probes still require a separate authorized plan. Use cancel(..., confirm=True) to distinguish cancelled, cancel_requested during an active publish, and published. Query get_status until a terminal state. An unknown incident is rejected. The recorder retains up to 4096 cancellation receipts, expiring them with archive retention. Drain pending and cancelled work before rolling back to older binaries.

Use read_index(incident_id, revision=1, cursor="", limit=64) to retrieve up to 128 frame summaries per page. Continue with next_cursor until empty. Tokens bind to the verified archive ID. Revision 1 comes from the recorder. Later revisions up to 32 must be installed by the authorized publisher in the private revisions directory as INCIDENT.rN.etrace, preserving the request ID, scope, incident ID and previous archive digest in the parent list. Every read verifies the chain. Retire those files separately when the original incident expires.
