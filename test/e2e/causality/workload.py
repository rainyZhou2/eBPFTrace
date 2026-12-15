"""Attach only to the short-lived child in this test's Linux VM."""
import os
import time

from etrace_flight_recorder import Collective, EventSender

pid = os.fork()
if pid:
    os.environ["ETRACE_PID"] = str(pid)
    os.execvp("etrace", ["etrace", "agent", "-config", "/keys/agent.yaml"])

path = os.environ["ETRACE_FACT_SOCKET"]
deadline = time.monotonic() + 100
# Do not start the measured task until the client has observed a live scheduler.
while not os.path.exists("/sockets/scheduler-ready"):
    if os.getppid() == 1 or time.monotonic() >= deadline:
        raise TimeoutError("scheduler readiness not confirmed")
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
            with open("/sockets/arrival.tmp", "x", encoding="ascii") as marker:
                marker.write(str(time.time_ns()))
            os.replace("/sockets/arrival.tmp", "/sockets/arrival")
    # Keep the PID reserved until the collector has consumed its last complete interval.
    for _ in range(90):
        time.sleep(.5)
        if os.getppid() == 1 or time.monotonic() > deadline:
            break
