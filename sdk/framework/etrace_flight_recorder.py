"""Opt-in collective facts. Only the in-process PyTorch API may supply pickle data."""

import base64
import errno
import json
import math
import os
import socket
import threading
import time
import uuid
from collections import OrderedDict
from dataclasses import dataclass
from typing import Optional, Tuple

_PHASES = ("HOST_ARRIVAL", "ENQUEUED", "DEVICE_READY", "TRANSFER", "DEVICE_COMPLETE")
_TYPES = {"Float": ("float32", 4), "Double": ("float64", 8), "BFloat16": ("bfloat16", 2),
          "Half": ("float16", 2), "Int": ("int32", 4), "Long": ("int64", 8),
          "Short": ("int16", 2), "Bool": ("bool", 1), "Byte": ("uint8", 1), "Char": ("int8", 1)}
_TYPES.update({name: (name, width) for name, width in list(_TYPES.values())})


def _number(value, bits=64, minimum=0):
    if type(value) is not int or not minimum <= value < 1 << bits:
        raise ValueError("invalid unsigned value")
    return value


def _label(value, limit=128):
    if not isinstance(value, str) or not value.isprintable() or not 0 < len(value.encode()) <= limit:
        raise ValueError("invalid identifier")
    return value


def _identity(kind, value, generation, scope):
    return dict(kind=kind, opaque_id=base64.b64encode(value.encode()).decode("ascii"),
                generation=generation, scope=scope, partial=not generation)


def _thread(host):
    tid = threading.get_native_id()
    try:
        with open(f"/proc/self/task/{tid}/stat", encoding="ascii", errors="replace") as stat:
            ticks = int(stat.read(4096).rsplit(")", 1)[1].split()[19])
        generation = ticks * 1_000_000_000 // os.sysconf("SC_CLK_TCK")
    except (OSError, IndexError, ValueError):
        generation = 0
    return _identity("thread", f"{os.getpid()}:{tid}", generation, host)


@dataclass(frozen=True)
class CollectiveKey:
    job_attempt: str
    group_uuid: str
    membership_epoch: int
    sequence_namespace: str
    sequence: int


@dataclass(frozen=True)
class Collective:
    group_uuid: str
    membership_epoch: int
    sequence: int
    rank: int
    members: Tuple[int, ...]
    name: str
    count: int
    dtype: str
    nbytes: int
    sequence_namespace: str = "torch_pg"
    root: Optional[int] = None
    direction: str = ""
    device_uuid: str = ""

    def __post_init__(self):
        for value in (self.name, self.dtype, self.sequence_namespace, self.group_uuid):
            _label(value)
        for value in (self.direction, self.device_uuid):
            if value != "":
                _label(value)
        _number(self.membership_epoch, minimum=1)
        _number(self.sequence)
        _number(self.count)
        _number(self.nbytes)
        if not isinstance(self.members, (tuple, list)) or not 1 <= len(self.members) <= 4096:
            raise ValueError("invalid group size")
        object.__setattr__(self, "members", tuple(_number(m, 32) for m in self.members))
        if len(set(self.members)) != len(self.members) or _number(self.rank, 32) not in self.members:
            raise ValueError("invalid membership")
        if self.root is not None and _number(self.root, 32) not in self.members:
            raise ValueError("root outside group")

    def payload(self, phase, host, outcome=None):
        if phase not in _PHASES:
            raise ValueError("unknown collective phase")
        descriptor = dict(name=self.name, count=self.count, dtype=self.dtype, direction=self.direction)
        if self.root is not None:
            descriptor["root"] = self.root
        result = dict(group_uuid=self.group_uuid, membership_epoch=self.membership_epoch,
                      sequence_namespace=self.sequence_namespace, sequence=self.sequence, rank=self.rank,
                      phase=phase, bytes=self.nbytes, members=list(self.members), operation=descriptor)
        if outcome is not None:
            if outcome not in ("SATISFIED", "ERROR", "CANCELLED", "TIMED_OUT"):
                raise ValueError("unknown outcome")
            result["outcome"] = outcome
        if self.device_uuid:
            result["device"] = _identity("gpu", self.device_uuid, 1, host)
        return result


def _fact(op, phase, timestamp, error, host, job, provider, outcome=None, domain="unix"):
    timestamp = _number(timestamp, 63, 1)
    error = _number(error, 63)
    if timestamp + error >= 1 << 63:
        raise ValueError("clock interval overflow")
    fact = dict(schema_version=1, job_id=job, host_id=host, provider=provider,
                stamp=dict(domain=domain, raw_ns=timestamp, normalized_ns=timestamp,
                           uncertainty_ns=error, calibration_epoch=1),
                resources=[_identity("collective_group", op.group_uuid, op.membership_epoch, job)],
                collective=op.payload(phase, host, outcome))
    if outcome not in ("ERROR", "CANCELLED", "TIMED_OUT"):
        fact["point_predecessors_complete"] = True
    return fact


def _group(row):
    pg = row.get("process_group")
    if isinstance(pg, dict):
        return _label(pg.get("group_uid"))
    if isinstance(pg, (tuple, list)) and len(pg) == 2:
        return _label(pg[0])
    return _label(row.get("group_name"))


def _translate(row, job, host, attempt, epoch, namespace, error):
    if row.get("is_p2p") or row.get("state") not in ("scheduled", "enqueued", "started", "completed", "retired"):
        raise ValueError("unsupported record")
    group = _group(row)
    name = _label(row["profiling_name"]).removeprefix("nccl:")
    if name not in ("all_reduce", "all_gather", "_all_gather_base", "reduce_scatter",
                    "_reduce_scatter_base", "all_to_all", "broadcast", "reduce"):
        raise ValueError("unsupported operation")
    if name in ("broadcast", "reduce") and row.get("root") is None:
        raise ValueError("missing root")
    if "input_sizes" in row:
        sizes, dtypes = row["input_sizes"], row["input_dtypes"]
        if len(sizes) != 1 or len(dtypes) != 1 or len(sizes[0]) > 64:
            raise ValueError("ambiguous tensor descriptor")
        count = math.prod(_number(x, 63) for x in sizes[0])
        dtype, width = _TYPES[dtypes[0]]
    else:
        count = _number(row["numel"])
        dtype, width = _TYPES[row["dtype"]]
    sequence = row.get("collective_seq_id", row.get("seq_id"))
    op = Collective(group, epoch, sequence, row["rank"], row["members"], name, count, dtype,
                    count * width, f"{namespace}:{attempt}", row.get("root"))
    created = _number(row["time_created_ns"], 63, 1)
    facts = [_fact(op, "ENQUEUED", created, error, host, job, "etrace-pytorch-fr")]
    last = created
    for key, phase in (("time_discovered_started_ns", "DEVICE_READY"),
                       ("time_discovered_completed_ns", "DEVICE_COMPLETE")):
        observed = row.get(key)
        if observed is None or observed == 0:
            continue
        last = _number(observed, 63, last)
        # A discovery timestamp only bounds the device event from above.
        radius = (observed - created + 1) // 2
        facts.append(_fact(op, phase, observed - radius, error + radius, host, job, "etrace-pytorch-fr",
                           "SATISFIED" if phase == "DEVICE_COMPLETE" else None,
                           domain="unix_bracket" if radius > 0 else "unix"))
    return facts


def translate_flight_recorder_entry(entry, *, job_id, host_id, job_attempt, membership_epoch,
                                    sequence_namespace="torch_pg", clock_error_ns=1_000_000_000):
    try:
        return _translate(entry, job_id, host_id, job_attempt, membership_epoch,
                          sequence_namespace, clock_error_ns)[-1]
    except (KeyError, TypeError, ValueError, AttributeError, IndexError):
        return None


def translate_dump(entries, **kwargs):
    if not isinstance(entries, (list, tuple)) or len(entries) > 65536:
        raise ValueError("oversized trace")
    return [fact for row in entries if (fact := translate_flight_recorder_entry(row, **kwargs))]


class EventSender:
    def __init__(self, socket_path, *, job_id, clock_error_ns, host_id="", host_monotonic=False):
        if not isinstance(socket_path, str) or not os.path.isabs(socket_path) or "\0" in socket_path:
            raise ValueError("absolute socket path required")
        if len(os.fsencode(socket_path)) >= 108:
            raise ValueError("socket path too long")
        self.path = socket_path
        self.host = _label(host_id, 256) if host_id else ""
        self.job = _label(job_id, 256)
        self.error = _number(clock_error_ns, 63)
        self.host_monotonic = host_monotonic
        self._lock = threading.Lock()
        self._seen = OrderedDict()
        self._sources = {}
        self._pid = os.getpid()
        self.sequence = self.dropped = self.invalid = 0
        self._socket = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
        self._socket.setblocking(False)
        try:
            self._socket.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 4 * 1024 * 1024)
        except OSError:
            pass

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()

    def close(self):
        with self._lock:
            self._socket.close()

    def _send(self, fact, key=None, *, allow_yield=False):
        if self._pid != os.getpid():
            raise RuntimeError("re-open EventSender after fork")
        with self._lock:
            if key is not None and key in self._seen:
                return False
            # The solver binds each source instance to exactly one host and provider.
            provider = fact["provider"]
            if provider not in self._sources:
                self._sources[provider] = (uuid.uuid4().hex, 0)
            source, previous = self._sources[provider]
            self._sources[provider] = (source, previous + 1)
            self.sequence += 1
            fact["id"] = dict(source_instance=source, sequence=previous + 1)
            payload = json.dumps(fact, separators=(",", ":"), ensure_ascii=False).encode()
            if len(payload) <= 65536:
                attempts = 26 if allow_yield else 1
                for attempt in range(attempts):
                    try:
                        if self._socket.sendto(payload, self.path) == len(payload):
                            if key is not None:
                                self._seen[key] = None
                                if len(self._seen) > 65536:
                                    self._seen.popitem(last=False)
                            return True
                        break
                    except OSError as exc:
                        if allow_yield and attempt + 1 < attempts and exc.errno in (
                                errno.EAGAIN, errno.EWOULDBLOCK, errno.ENOBUFS):
                            time.sleep(0.0002)
                            continue
                        self.dropped += 1
                        return False
            self.dropped += 1
            return False

    def emit(self, op, phase, timestamp_ns=None, *, outcome=None, uncertainty_ns=0, external_id=None,
             transfer_id=None):
        local = self.host_monotonic and timestamp_ns is None and phase == "HOST_ARRIVAL"
        before = time.time_ns() if local else 0
        raw = time.monotonic_ns() if local else 0
        stamp = time.time_ns() if timestamp_ns is None else timestamp_ns
        extra = _number(uncertainty_ns, 63)
        error = self.error + extra
        if local:
            error += abs(stamp - before)
        domain = "unix_bracket" if (extra > 0 and not local) else "unix"
        fact = _fact(op, phase, stamp, error, self.host, self.job, "etrace-pytorch", outcome, domain=domain)
        if local:
            fact["stamp"].update(domain="monotonic", raw_ns=raw)
        if phase == "HOST_ARRIVAL":
            fact["actor"] = _thread(self.host)
        if external_id is not None:
            if phase != "DEVICE_READY":
                raise ValueError("external prerequisite requires a readiness observation")
            token = _number(external_id, minimum=1)
            fact["resources"].append(_identity("cuda_external", str(token), 1, self.host))
        if transfer_id is not None:
            if phase not in ("DEVICE_READY", "TRANSFER", "DEVICE_COMPLETE") or outcome in ("CANCELLED", "ERROR", "TIMED_OUT"):
                raise ValueError("transfer binding requires a successful protocol phase")
            fact["resources"].append(_identity("collective_transfer", _label(transfer_id), op.membership_epoch, self.job))
        return self._send(fact)

    def emit_latency(self, kind, begin_ns, end_ns):
        if kind not in ("STEP", "TTFT", "TPOT"):
            raise ValueError("unsupported latency observation")
        begin = _number(begin_ns, 63, 1)
        end = _number(end_ns, 63, 1)
        if end <= begin or end + self.error >= 1 << 63:
            raise ValueError("invalid application time interval")

        def stamp(ns):
            return dict(domain="unix", raw_ns=ns, normalized_ns=ns,
                        uncertainty_ns=self.error, calibration_epoch=1)

        return self._send(dict(schema_version=1, job_id=self.job, host_id=self.host,
                               provider="etrace-pytorch", stamp=stamp(begin),
                               observation=dict(kind=kind, end=stamp(end))))

    def emit_dump(self, dump, *, rank, membership_epoch):
        entries, config = dump.get("entries", []), dump.get("pg_config", {})
        if not isinstance(entries, (list, tuple)) or len(entries) > 65536 or not isinstance(config, dict):
            raise ValueError("invalid or oversized trace")
        sent = 0
        for entry in entries:
            try:
                group = _group(entry)
                members = config[group]["ranks"]
                if isinstance(members, str):
                    if len(members) > 65536:
                        raise ValueError("oversized membership")
                    members = json.loads(members)
                row = dict(entry, members=members, rank=rank)
                facts = _translate(row, self.job, self.host, self.job, membership_epoch, "torch_fr", self.error)
            except (KeyError, TypeError, ValueError, AttributeError, IndexError, RecursionError):
                self.invalid += 1
                continue
            for fact in facts:
                c = fact["collective"]
                key = (group, membership_epoch, c["sequence"], rank, c["phase"])
                sent += self._send(fact, key, allow_yield=True)
        return sent

    def capture(self, *, membership_epoch):
        import torch
        import torch.distributed as dist
        api = torch._C._distributed_c10d
        if hasattr(api, "_dump_nccl_trace_json"):
            dump = json.loads(api._dump_nccl_trace_json(True, False))
        else:
            import pickle
            # Only deserialize bytes freshly returned by the loaded PyTorch runtime.
            dump = pickle.loads(api._dump_nccl_trace(True, False, False))
        return self.emit_dump(dump, rank=dist.get_rank(), membership_epoch=membership_epoch)
