"""Attach only to the short-lived child in this test's Linux VM."""
import os
import time

from etrace_flight_recorder import Collective, EventSender

pid = os.fork()
if pid:
    os.environ["ETRACE_PID"] = str(pid)
    os.execvp("etrace", ["etrace", "agent", "-config", "/config/agent.yaml"])

path = os.environ["ETRACE_FACT_SOCKET"]
deadline = time.monotonic() + 100
while not os.path.exists(path) and time.monotonic() < deadline:
    time.sleep(.1)
with EventSender(path, job_id="training-1", clock_error_ns=1000000, host_monotonic=True) as sender:
    for seq in range(1, 10):
        time.sleep(.4)
        if os.getppid() == 1 or time.monotonic() > deadline:
            break
        op = Collective("linux", 1, seq, 0, (0, 1), "all_reduce", 32, "float32", 128)
        assert sender.emit(op, "HOST_ARRIVAL")
        if seq == 9:
            # Controlled device phase. Real cross-machine validation uses the CUDA workload.
            time.sleep(.015)
            assert sender.emit(op, "DEVICE_READY", transfer_id="step9")
    # Keep the PID reserved until the collector has consumed its last complete interval.
    time.sleep(45)
