import contextlib
import json
import os
import socket
import struct
import threading
from pathlib import Path

from etrace_process_group import ActivitySession


@contextlib.contextmanager
def record(rank, size, *, timing_only=False):
    base = Path(__file__).resolve().parent
    adapter = base / ("old" if os.environ.get("OLD") == "1" else "adapter")
    host = socket.gethostname()
    job = os.environ["TEST_JOB"]
    source = f"activity-{job}-{rank}"
    dev = os.environ["CUDA_VISIBLE_DEVICES"][4:].replace("-", "").lower()
    ident = {
        "host": host,
        "pid": os.getpid(),
        "boot": Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
        "pidns": os.stat("/proc/self/ns/pid").st_ino,
        "source": source,
        "device": dev,
        "rank": rank,
        "generation": int(Path("/proc/self/stat").read_text().rsplit(")", 1)[1].split()[19])
        * 10**9
        // os.sysconf("SC_CLK_TCK"),
    }
    Path("identity.json").write_text(json.dumps(ident))
    Path("map.json").write_text(
        json.dumps(
            dict(job_id=job, host_id=host, devices=[dict(uuid=dev, generation=1, source=source, epoch=1)])
        )
    )
    Path("sink.capabilities").write_text(
        json.dumps(dict(contract_revision=1, payload_tags=[32, 33], stream_receipts=1))
    )
    path = str(Path.cwd() / "sink")
    os.environ.update(
        ETRACE_FACT_SOCKET=path,
        ETRACE_JOB_ID=job,
        ETRACE_HOST_ID=host,
        ETRACE_MEMBERSHIP_EPOCH="1",
        ETRACE_CLOCK_ERROR_NS="50000000",
        ETRACE_DEVICE_MAP_FILE=str(Path.cwd() / "map.json"),
    )
    if not timing_only:
        os.environ.update(
            ETRACE_COVERAGE_RECEIPT=str(Path.cwd() / "receipt"),
            NCCL_PROFILER_PLUGIN=str(adapter / "libnccl-profiler-etrace.so"),
        )
    stop = threading.Event()
    errors = []
    stats = dict(events=0, control=0, timing_only=timing_only)

    def collect():
        try:
            with open("events.jsonl", "xb") as raw, open("streams.jsonl", "xb") as ctrl:
                while True:
                    try:
                        pkt, anc, flags, _ = sink.recvmsg(65536, 128)
                    except socket.timeout:
                        if stop.is_set():
                            break
                        continue
                    creds = [
                        struct.unpack("3i", v)[0]
                        for lev, k, v in anc
                        if lev == socket.SOL_SOCKET and k == socket.SCM_CREDENTIALS
                    ]
                    if flags or creds != [ident["pid"]]:
                        raise RuntimeError("truncation or unexpected sender")
                    if pkt.startswith(b"ETRACE/1 "):
                        ctrl.write(pkt[9:] + b"\n")
                        stats["control"] += 1
                    else:
                        raw.write(pkt + b"\n")
                        stats["events"] += 1
                for stream in [raw, ctrl]:
                    stream.flush()
                    os.fsync(stream.fileno())
        except Exception as exc:
            errors.append(str(exc))

    with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as sink:
        sink.setsockopt(socket.SOL_SOCKET, socket.SO_PASSCRED, 1)
        sink.bind(path)
        sink.settimeout(0.4)
        worker = threading.Thread(target=collect)
        worker.start()
        try:
            with ActivitySession(str(adapter / "libetrace-cupti.so"), timing_only=timing_only) as session:
                yield
            stats.update(cupti_dropped=session.dropped, shutdown_error=session.shutdown_error)
        finally:
            stop.set()
            worker.join(6)
            Path("sink").unlink(missing_ok=True)
            stats.update(errors=errors, closed=not worker.is_alive())
            Path("stats.json").write_text(json.dumps(stats))
        if not stats["closed"] or not stats["events"] or errors or stats["shutdown_error"]:
            raise RuntimeError(stats)
