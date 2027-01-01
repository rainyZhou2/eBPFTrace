# SPDX-License-Identifier: Apache-2.0
"""Bounded local eTrace datagram capture and source verification for an isolated runner."""

from contextlib import contextmanager
from collections import Counter
import json
import os
from pathlib import Path
import socket
import struct
import subprocess
import sys
import tempfile
import time


def receive(fd, sender_pid, out, *, ready=None):
    cred = struct.Struct("3i")
    deadline = time.monotonic() + 240
    with (
        socket.socket(fileno=fd) as receiver,
        (out / "events.jsonl").open("xb") as facts,
        (out / "receipts.jsonl").open("xb") as receipts,
    ):
        receiver.settimeout(90)
        if ready is None:
            Path(receiver.getsockname() + ".ready").touch(exist_ok=False)
        else:
            ready()
        for _ in range(20000):
            payload, meta, flags, _ = receiver.recvmsg(65536, socket.CMSG_SPACE(cred.size))
            pids = [
                cred.unpack(raw)[0]
                for level, tag, raw in meta
                if level == socket.SOL_SOCKET and tag == socket.SCM_CREDENTIALS
            ]
            if flags or pids != [sender_pid] or time.monotonic() > deadline:
                raise RuntimeError("invalid datagram source, size or deadline")
            if not payload:
                return
            if payload.startswith(b"ETRACE/1 "):
                receipts.write(payload[9:] + b"\n")
            else:
                facts.write(payload + b"\n")
        raise RuntimeError("inference evidence budget exhausted")


def read_rows(path):
    with path.open() as stream:
        for line in stream:
            yield json.loads(line)


def audit(out):
    sources, kinds, outputs = Counter(), Counter(), Counter()
    gaps, incomplete = 0, False
    for event in read_rows(out / "events.jsonl"):
        source = event["id"]["source_instance"]
        sources[source] += 1
        incomplete |= int(event["id"]["sequence"]) != sources[source]
        gaps += int("gap" in event)
        if "batch_membership" in event:
            kinds["BATCH_" + event["batch_membership"]["phase"]] += 1
        if "workload_phase" in event:
            phase = event["workload_phase"]
            kinds[phase["phase"]] += 1
            if phase["phase"] == "OUTPUT":
                key = phase["unit_key"]
                incomplete |= int(phase["token_index"]) != outputs[key]
                outputs[key] += int(phase["output_tokens"])
    closed = {row["source"]: row for row in read_rows(out / "receipts.jsonl") if row["closed"]}
    complete = (
        not incomplete
        and not gaps
        and bool(sources)
        and sources.keys() == closed.keys()
        and all(not r["dropped"] and r["sent"] == r["last"] == sources[k] for k, r in closed.items())
    )
    return dict(
        complete=complete,
        events=sum(sources.values()),
        closed_sources=len(closed),
        kinds=kinds,
        outputs=outputs,
        gaps=gaps,
    )


@contextmanager
def _cold_window(receiver, out):
    path = receiver.getsockname()
    fd = receiver.fileno()
    proc = subprocess.Popen(
        [sys.executable, "-B", __file__, str(fd), str(os.getpid()), str(out)], pass_fds=(fd,)
    )
    try:
        for _ in range(500):
            if Path(path + ".ready").exists():
                break
            if proc.poll() is not None:
                raise RuntimeError("collector failed during startup")
            time.sleep(0.01)
        else:
            raise TimeoutError("collector startup timeout")
        yield
    finally:
        try:
            if proc.poll() is None:
                with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as control:
                    control.settimeout(2)
                    control.sendto(b"", path)
            if proc.wait(timeout=5):
                raise RuntimeError("local inference collector failed")
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=5)


@contextmanager
def capture(out, version, epoch, error_ns, *, callback=None, job=None, collector=None):
    from etrace_flight_recorder import EventSender
    from inference import InferenceCallbacks

    job = job or out.name
    with tempfile.TemporaryDirectory(prefix="facts-") as tmp:
        path = str(Path(tmp).resolve() / "facts.sock")
        Path(path + ".capabilities").write_text(
            json.dumps(dict(contract_revision=1, payload_tags=[35, 37], stream_receipts=1))
        )
        with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as receiver:
            receiver.setsockopt(socket.SOL_SOCKET, socket.SO_PASSCRED, 1)
            receiver.bind(path)
            window = _cold_window if collector is None else collector.window
            counts = {}
            with window(receiver, out):
                with EventSender(
                    path, job_id=job, host_id=socket.gethostname(), clock_error_ns=error_ns
                ) as sender:
                    hooks = (
                        callback(sender)
                        if callback
                        else InferenceCallbacks(
                            sender, "vllm", run_key=job, engine_epoch=epoch, engine_version=version
                        )
                    )
                    with hooks as cb:
                        yield cb, counts
                counts.update(
                    queue_drops=cb.dropped,
                    delivery_errors=cb.delivery_errors,
                    sender_drops=sender.dropped,
                    unsupported=cb.unsupported_contract,
                    receipt_errors=sender.receipt_errors,
                    invalid=sender.invalid,
                )


if __name__ == "__main__":
    receive(int(sys.argv[1]), int(sys.argv[2]), Path(sys.argv[3]))
