"""Opt-in collective facts. Only the in-process PyTorch API may supply pickle data."""

import base64
import errno
import json
import math
import os
import random
import socket
import threading
import time
import uuid
from collections import OrderedDict
from dataclasses import dataclass
from typing import Optional, Tuple

from etrace_capabilities import read_document, supports
from etrace_membership import MAX_RANKS, load_groups, rank_digest
from etrace_phases import phase_name
from etrace_protocol import ProtocolEvidence

_TYPES = {"Float": ("float32", 4), "Double": ("float64", 8), "BFloat16": ("bfloat16", 2),
          "Half": ("float16", 2), "Int": ("int32", 4), "Long": ("int64", 8),
          "Short": ("int16", 2), "Bool": ("bool", 1), "Byte": ("uint8", 1), "Char": ("int8", 1)}
_TYPES.update({name: (name, width) for name, width in list(_TYPES.values())})


def _number(value, bits=64, minimum=0):
    if type(value) is not int or not minimum <= value < 1 << bits:
        raise ValueError("invalid unsigned value")
    return value


LATENCY_KINDS = ("STEP", "TTFT", "TPOT")
_PRESSURE_ERRORS = (errno.EAGAIN, errno.EWOULDBLOCK, errno.ENOBUFS)
_DATAGRAM_ATTEMPTS = 26
_FINAL_RECEIPT_SECONDS = .025


def validate_latency(kind, begin_ns, end_ns, clock_error_ns):
    if kind not in LATENCY_KINDS:
        raise ValueError("unsupported latency observation")
    _number(begin_ns, 63, 1)
    _number(end_ns, 63, 1)
    if end_ns <= begin_ns or end_ns + clock_error_ns >= 1 << 63:
        raise ValueError("invalid application time interval")


def _label(value, limit=128):
    if not isinstance(value, str) or not value.isprintable() or not 0 < len(value.encode()) <= limit:
        raise ValueError("invalid identifier")
    return value


def invocation_fields(row):
    """Normalize protocol metadata. Record IDs and observation order never imply a retry."""
    if not isinstance(row, dict):
        raise ValueError("invalid collective invocation metadata")
    attempt = _number(row.get("attempt", row.get("retry_generation", 0)), 32)
    if "retry_generation" in row and _number(row["retry_generation"], 32) != attempt:
        raise ValueError("conflicting collective attempts")
    channel = _number(row["channel"], 32) if "channel" in row else None
    segment = _number(row["segment"], 32) if "segment" in row else None
    if segment is not None and channel is None:
        raise ValueError("segment requires a channel")
    return attempt, channel, segment


def invocation_namespace(namespace, channel, segment):
    # A separately submitted shard has its own completion. Proxy steps share their parent operation.
    if channel is None:
        return namespace
    return f"{namespace}:channel:{channel}" + ("" if segment is None else f":segment:{segment}")


def _identity(kind, value, generation, scope):
    return dict(kind=kind, opaque_id=base64.b64encode(value.encode()).decode("ascii"),
                generation=generation, scope=scope, partial=not generation)


def _device_catalog(job, host):
    path = os.environ.get("ETRACE_DEVICE_MAP_FILE")
    if not path:
        return {}
    doc = read_document(path, 1 << 20)
    if (not host or doc["job_id"] != job or doc["host_id"] != host or not isinstance(doc["devices"], list)
            or len(doc["devices"]) > 1024):
        raise ValueError("invalid device inventory")
    catalog = {}
    for row in doc["devices"]:
        uuid = row["uuid"]
        parent = row.get("physical_uuid", uuid)
        for value in (uuid, parent):
            if (not isinstance(value, str) or len(value) != 32 or value == "0"*32
                    or any(ch not in "0123456789abcdef" for ch in value)):
                raise ValueError("invalid CUDA device UUID")
        identity = _identity("gpu_partition" if uuid != parent else "gpu", uuid,
                             _number(row["generation"], minimum=1), host)
        if uuid != parent:
            _number(row["physical_generation"], minimum=1)
        key = identity["opaque_id"]
        if key in catalog:
            raise ValueError("duplicate device registration")
        catalog[key] = identity
    return catalog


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
    attempt: int = 0
    channel: Optional[int] = None
    segment: Optional[int] = None
    bridge_id: str = ""

    def __post_init__(self):
        for value in (self.name, self.dtype, self.sequence_namespace, self.group_uuid):
            _label(value)
        for value in (self.direction, self.device_uuid):
            if value != "":
                _label(value)
        _number(self.membership_epoch, minimum=1)
        _number(self.sequence)
        _number(self.attempt, 32)
        if self.channel is not None:
            _number(self.channel, 32)
        if self.segment is not None:
            _number(self.segment, 32)
            if self.channel is None:
                raise ValueError("segment requires a channel")
        if self.bridge_id:
            _label(self.bridge_id)
        _number(self.count)
        _number(self.nbytes)
        if not isinstance(self.members, (tuple, list)) or not 1 <= len(self.members) <= MAX_RANKS:
            raise ValueError("invalid group size")
        object.__setattr__(self, "members", tuple(_number(m, 32) for m in self.members))
        if len(set(self.members)) != len(self.members) or _number(self.rank, 32) not in self.members:
            raise ValueError("invalid membership")
        if self.root is not None and _number(self.root, 32) not in self.members:
            raise ValueError("root outside group")

    def payload(self, phase, host, outcome=None):
        phase = phase_name(phase)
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
        if self.attempt:
            result["attempt"] = self.attempt
        if self.channel is not None:
            result["channel"] = self.channel
        if self.segment is not None:
            result["segment"] = self.segment
        if self.bridge_id:
            result["bridge_id"] = self.bridge_id
        if self.device_uuid:
            result["device"] = _identity("gpu", self.device_uuid, 0, host)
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
    retry, channel, segment = invocation_fields(row)
    ns = invocation_namespace(f"{namespace}:{attempt}", channel, segment)
    op = Collective(group, epoch, sequence, row["rank"], row["members"], name, count, dtype,
                    count * width, ns, row.get("root"), attempt=retry, channel=channel, segment=segment)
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
        self._lock = threading.Condition()
        self._closed = False
        self._retrying = set()
        self._seen = OrderedDict()
        self._sources = {}
        self._sent = {}
        self._pulse = 0
        self._heartbeat = None
        self._pid = os.getpid()
        self.sequence = self.dropped = self.invalid = self.unsupported_contract = 0
        self.delivery_retries = 0
        self._extended = supports(33, self.path)
        self._devices = _device_catalog(self.job, self.host)
        self._groups = load_groups(self.job) if self._extended else {}
        self._protocol = ProtocolEvidence(self.job, self.host) if self._extended else None
        self._membership_lock = threading.Lock()
        self._published = {}
        self._socket = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
        self._socket.setblocking(False)
        try:
            self._socket.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 4 * 1024 * 1024)
        except OSError:
            # Some kernels cap the local datagram buffer below the burst target.
            if self._socket.getsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF) < 65536:
                self._socket.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 65536)

        try:
            doc = read_document(os.environ.get("ETRACE_CAPABILITIES_FILE", self.path + ".capabilities"), 65536)
        except (OSError, ValueError, RecursionError):
            doc = {}
        self._capabilities = doc
        self.receipt_errors = 0
        if type(doc.get("stream_receipts")) is int and doc["stream_receipts"] == 1:
            self._heartbeat = threading.Thread(target=self._pulses, name="etrace-receipts", daemon=True)
            self._heartbeat.start()

    def _write_datagram(self, payload):
        return self._socket.sendto(payload, self.path)

    def _receipt_payload(self, provider, closed):
        self._pulse += 1
        source, last = self._sources[provider]
        sent = self._sent.get(provider, 0)
        doc = dict(job=self.job, host=self.host, provider=provider, source=source, pulse=self._pulse,
                   closed=closed, first=int(last != 0), last=last, sent=sent, dropped=last-sent, watermark=last)
        return b"ETRACE/1 " + json.dumps(doc, separators=(",", ":")).encode()

    def _receipt(self, provider):
        if not self._heartbeat or self._pid != os.getpid():
            return
        payload = self._receipt_payload(provider, False)
        try:
            if self._write_datagram(payload) != len(payload):
                self.receipt_errors += 1
        except OSError:
            self.receipt_errors += 1

    def _final_receipt(self, payload, deadline):
        for attempt in range(_DATAGRAM_ATTEMPTS):
            try:
                if self._write_datagram(payload) == len(payload):
                    return
                break
            except OSError as error:
                if error.errno not in _PRESSURE_ERRORS or attempt + 1 == _DATAGRAM_ATTEMPTS:
                    break
                cap = min(.0002 * (1 << attempt), .002, deadline - time.monotonic())
                if cap <= 0:
                    break
                time.sleep(random.uniform(cap / 2, cap))
                if time.monotonic() >= deadline:
                    break
                self.delivery_retries += 1
        self.receipt_errors += 1

    def _pulses(self):
        with self._lock:
            while not self._lock.wait_for(lambda: self._closed, 5):
                for provider in self._sources:
                    if provider not in self._retrying:
                        self._receipt(provider)

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()

    def close(self):
        if self._pid != os.getpid():
            self._socket.close()
            return
        with self._lock:
            if self._closed:
                return
            self._closed = True
            # Freeze counters before waking pending senders. No waits under the sender lock.
            final = [self._receipt_payload(p, True) for p in self._sources] if self._heartbeat else []
            self._lock.notify_all()
        try:
            deadline = time.monotonic() + _FINAL_RECEIPT_SECONDS
            for payload in final:
                self._final_receipt(payload, deadline)
        finally:
            self._socket.close()
        if self._heartbeat:
            self._heartbeat.join(timeout=1)
            if self._heartbeat.is_alive():
                raise TimeoutError("SDK receipt worker did not stop")

    def _backoff(self, provider, attempt, deadline, retry_budget_ms):
        delay = .0002
        if deadline is not None:
            remaining = (deadline - time.monotonic_ns()) / 1e9
            if remaining <= 0:
                return False
            cap = min(.0002 * (1 << attempt), retry_budget_ms / 12000, remaining)
            delay = random.uniform(cap / 2, cap)
        self._retrying.add(provider)
        try:
            if self._lock.wait_for(lambda: self._closed, delay):
                return False
            return deadline is None or time.monotonic_ns() < deadline
        finally:
            self._retrying.remove(provider)

    def _write_locked(self, provider, payload, allow_yield, deadline, retry_budget_ms):
        attempts = _DATAGRAM_ATTEMPTS if allow_yield else 1
        for attempt in range(attempts):
            try:
                return self._write_datagram(payload) == len(payload)
            except OSError as error:
                if error.errno not in _PRESSURE_ERRORS or attempt + 1 == attempts:
                    return False
                if not self._backoff(provider, attempt, deadline, retry_budget_ms):
                    return False
                self.delivery_retries += 1
        return False

    def _advance(self, provider, count, *, deadline=None, retry_budget_ms=None):
        opening = None
        if provider not in self._sources:
            self._sources[provider] = (uuid.uuid4().hex, 0)
            if self._heartbeat and not self._closed:
                opening = self._receipt_payload(provider, False)
        source, previous = self._sources[provider]
        # Reserve this sequence before a retry releases the lock or close snapshots the stream.
        current = (source, previous + count)
        self._sources[provider] = current
        self.sequence += count
        if opening and not self._write_locked(provider, opening, deadline is not None, deadline, retry_budget_ms):
            self.receipt_errors += 1
        return current

    def _skip_latency(self, count):
        with self._lock:
            self._advance("etrace-pytorch", count)
            self.dropped += count

    def _send(self, fact, key=None, *, allow_yield=False, retry_budget_ms=None):
        if self._pid != os.getpid():
            raise RuntimeError("re-open EventSender after fork")
        deadline = time.monotonic_ns() + retry_budget_ms * 1_000_000 if retry_budget_ms is not None else None
        with self._lock:
            if key is not None and key in self._seen:
                return False
            provider = fact["provider"]
            source, sequence = self._advance(provider, 1, deadline=deadline, retry_budget_ms=retry_budget_ms)
            if self._closed or provider in self._retrying:
                self.dropped += 1
                return False
            fact["id"] = dict(source_instance=source, sequence=sequence)
            payload = json.dumps(fact, separators=(",", ":"), ensure_ascii=False).encode()
            if len(payload) > 65536 or not self._write_locked(provider, payload, allow_yield, deadline, retry_budget_ms):
                self.dropped += 1
                return False
            self._sent[provider] = self._sent.get(provider, 0) + 1
            if key is not None:
                self._seen[key] = None
                if len(self._seen) > 65536:
                    self._seen.popitem(last=False)
            return True

    def _publish_group(self, fact, group):
        header = {k: group[k] for k in ("group_uuid", "epoch", "rank_space", "count", "digest")}
        chunks = group.get("chunks", ())
        with self._membership_lock:
            # A failed datagram does not invalidate chunks already accepted by the socket.
            for index in range(self._published.get(group["digest"], 0), len(chunks)):
                chunk = dict(**header, chunk_index=index, chunk_count=len(chunks), mappings=chunks[index])
                event = dict(schema_version=1, contract_revision=1, provider=fact["provider"],
                             job_id=self.job, host_id=self.host, stamp=fact["stamp"], group_membership=chunk)
                if not self._send(event, allow_yield=True):
                    return False
                self._published[group["digest"]] = index + 1
        return True

    def _send_collective(self, fact, key=None, *, allow_yield=False):
        c = fact["collective"]
        members = c["members"]
        if "device" in c:
            c["device"] = self._devices.get(c["device"]["opaque_id"], c["device"])
        if not self._extended:
            if len(members) > 4096 or any(k in c for k in ("attempt", "channel", "bridge_id", "transport_id", "progress_service")):
                self.unsupported_contract += 1
                return False
            return self._send(fact, key, allow_yield=allow_yield)
        fact["contract_revision"] = 1
        c["rank_space"] = "RANK_GLOBAL"
        c["phase_origin"] = "flight_recorder" if fact["provider"] == "etrace-pytorch-fr" else "framework"
        if c["sequence_namespace"].startswith("torch_pg:p2p:"):
            try:
                src, dst = (int(n) for n in c["sequence_namespace"].split(":")[2:])
            except ValueError:
                self.invalid += 1
                return False
            if (c["sequence_namespace"] != f"torch_pg:p2p:{src}:{dst}" or sorted((src, dst)) != members or src == dst or c["operation"]["direction"] != f"{src}->{dst}"):
                self.invalid += 1
                return False
            send = c["rank"] == src
            c.update(src_rank=src, dst_rank=dst, role="SEND" if send else "RECV", peer_rank=dst if send else src)
        if len(members) > 4096 or c.get("bridge_id"):
            group = self._groups.get((c["group_uuid"], c["membership_epoch"], c["rank_space"]))
            pair = c["sequence_namespace"].startswith("torch_pg:p2p:")
            if not group or (not pair and (group["count"] != len(members) or
                                           group["rank_digest"] != rank_digest(members))):
                self.invalid += 1
                return False
            row = group["binding"]
            stamp = fact["stamp"]
            ns, error = stamp["normalized_ns"], stamp["uncertainty_ns"]
            if (row["global_rank"] != c["rank"] or row["process"]["scope"] != self.host
                    or ("device" in c and c["device"]["opaque_id"] != row["device"]["opaque_id"])
                    or ("device" in c and not c["device"]["partial"]
                        and (c["device"]["kind"] != row["device"]["kind"]
                             or c["device"]["generation"] != int(row["device"]["generation"])))
                    or int(row["valid_from_ns"]) > ns - error or ns + error >= int(row["valid_until_ns"])):
                self.invalid += 1
                return False
            if not self._publish_group(fact, group):
                return False
            del c["members"]
            c.update(device=row["device"], membership_ref=group["digest"])
            fact["resources"].append(row["process"])
            if c.get("bridge_id") and c["phase"] == "HOST_ARRIVAL":
                fact["resources"].append(_identity("operation_bridge", c["bridge_id"], c["membership_epoch"], self.job))
        return self._send(fact, key, allow_yield=allow_yield)

    def record_progress(self, op, begin_ns, end_ns):
        if not self._protocol or _number(begin_ns, 63, 1) >= _number(end_ns, 63, 1):
            raise ValueError("invalid progress service")
        if _identity("gpu", op.device_uuid, 0, self.host)["opaque_id"] not in self._devices:
            raise ValueError("unregistered progress device")
        self._protocol.record(op, begin_ns, end_ns)

    def progress_marker(self, op, phase, at_ns, *, generation, completed_bytes):
        """Ingest active device service boundaries with an independently observed progress counter."""
        if not self._protocol or _identity("gpu", op.device_uuid, 0, self.host)["opaque_id"] not in self._devices:
            raise ValueError("unregistered progress device")
        self._protocol.marker(op, phase, _number(at_ns, 63, 1), _number(generation, minimum=1),
                              _number(completed_bytes))

    def transport_consumed(self, op, event):
        """Receive the local REMOTE_CONSUME fact for this protocol operation before publishing its segment."""
        if not self._protocol:
            raise ValueError("unsupported transport evidence")
        self._protocol.delivered(op, event)

    def emit(self, op, phase, timestamp_ns=None, *, outcome=None, uncertainty_ns=0, external_id=None,
             transfer_id=None, measured_service=None, transport=None, segment_bytes=None):
        try:
            phase = phase_name(phase)
        except ValueError:
            self.invalid += 1
            raise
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
        if segment_bytes is not None:
            if (phase != "TRANSFER" or op.segment is None or _number(segment_bytes, 32, 1) > op.nbytes):
                raise ValueError("invalid observed segment length")
            fact["resources"].append(_identity("rdma_segment_bytes", str(segment_bytes), op.membership_epoch, self.job))
        intervals = [] if measured_service is None else [measured_service]
        if self._protocol and (phase == "DEVICE_COMPLETE" or (phase == "TRANSFER" and outcome)):
            service, binding = self._protocol.consume(op, segment_bytes)
            if outcome == "SATISFIED":
                if ((service and intervals and service != intervals)
                        or (binding and transport is not None and binding != transport)):
                    raise ValueError("conflicting protocol evidence")
                intervals = service or intervals
                transport = binding or transport
        if transport is not None or intervals:
            if not self._extended:
                self.unsupported_contract += 1
                return False
            if outcome != "SATISFIED" or phase not in ("TRANSFER", "DEVICE_COMPLETE"):
                raise ValueError("measured service and remote consumption require successful completion")
        if transport is not None:
            token, epoch = transport
            if op.channel is None or op.segment is None:
                raise ValueError("missing transport segment")
            fact["collective"].update(transport_id=_label(token), connection_epoch=_number(epoch, minimum=1))
            fact["resources"].append(_identity("rdma_transfer", token, epoch, self.job))
        if intervals and not self._send_progress(fact, intervals, op.membership_epoch, stamp):
            return False
        return self._send_collective(fact)

    def _send_progress(self, fact, intervals, epoch, stamp):
        device = self._devices.get(fact["collective"].get("device", {}).get("opaque_id"))
        for begin, end in intervals:
            if device is None or not _number(begin, 63, 1) < _number(end, 63, 1) <= stamp or end + self.error >= 1 << 63:
                raise ValueError("unregistered device or invalid measured service")
        token = _identity("communication_progress", uuid.uuid4().hex, epoch, self.host)

        def at(ns):
            return dict(domain="unix", raw_ns=ns, normalized_ns=ns, calibration_epoch=1, uncertainty_ns=self.error)

        references = []
        for begin, end in intervals:
            service = dict(schema_version=1, contract_revision=1, provider="etrace-pytorch", job_id=self.job,
                           host_id=self.host, resources=[device, token], stamp=at(begin),
                           execution=dict(kind="RESOURCE_SERVICE", end=at(end), predecessors_complete=True))
            if not self._send(service):
                return False
            references.append(service["id"])
        if len(references) == 1:
            fact["collective"]["progress_service"] = references[0]
        else:
            fact["collective"]["progress_services"] = references
        fact["resources"].insert(1, token)
        return True

    def emit_latency(self, kind, begin_ns, end_ns, *, allow_yield=False, retry_budget_ms=None):
        if retry_budget_ms is not None and (not allow_yield or type(retry_budget_ms) is not int
                                            or not 1 <= retry_budget_ms <= 250):
            raise ValueError("latency retry budget requires yielding and 1 to 250 ms")
        validate_latency(kind, begin_ns, end_ns, self.error)

        def stamp(ns):
            return dict(domain="unix", raw_ns=ns, normalized_ns=ns,
                        uncertainty_ns=self.error, calibration_epoch=1)

        return self._send(dict(schema_version=1, job_id=self.job, host_id=self.host,
                               provider="etrace-pytorch", stamp=stamp(begin_ns),
                               observation=dict(kind=kind, end=stamp(end_ns))), allow_yield=allow_yield,
                          retry_budget_ms=retry_budget_ms)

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
                    if len(members) > MAX_RANKS * 12:
                        raise ValueError("oversized membership")
                    members = json.loads(members)
                row = dict(entry, members=members, rank=rank)
                facts = _translate(row, self.job, self.host, self.job, membership_epoch, "torch_fr", self.error)
            except (KeyError, TypeError, ValueError, AttributeError, IndexError, RecursionError):
                self.invalid += 1
                continue
            for fact in facts:
                c = fact["collective"]
                key = (group, membership_epoch, c["sequence_namespace"], c["sequence"], c.get("attempt", 0),
                       c.get("channel"), c.get("segment"), rank, c["phase"])
                sent += self._send_collective(fact, key, allow_yield=True)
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
