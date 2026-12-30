import os
import re
import uuid

from .transport import ControlError, exchange

__all__ = ["CaptureClient", "ControlError"]


def _identifier(value):
    if not isinstance(value, str) or not re.fullmatch("[A-Za-z0-9_-]{1,128}", value):
        raise ValueError("invalid identifier")
    return value


def _number(value, low, high):
    if type(value) is not int or not low <= value <= high:
        raise ValueError("invalid integer limit")
    return value


class CaptureClient:
    def __init__(self, path, *, job, agent_uid, timeout_ms=6000, max_bytes=4 << 30):
        self._pid = os.getpid()
        self._path = os.fspath(path)
        if not isinstance(self._path, str) or not self._path.startswith("/") or not job or not isinstance(job, str):
            raise ValueError("absolute socket path and job required")
        self._uid = _number(agent_uid, 0, (1 << 32) - 1)
        self._timeout = _number(timeout_ms, 1, 30000) / 1000
        self._max_bytes = _number(max_bytes, 1, 4 << 30)
        self._scope = {"job": job}
        caps = self.get_capabilities()
        if caps.get("version") != 1 or caps.get("job") != job:
            raise PermissionError("wrong protocol or job")
        self._scope.update(capture_id=_identifier(caps["capture_id"]), generation=str(caps["generation"]))
        if not self._scope["generation"].isdecimal():
            raise ValueError("invalid process generation")

    def _call(self, op, request_id=None, **fields):
        if self._pid != os.getpid():
            raise RuntimeError("create a new capture client after fork")
        identifier = uuid.uuid4().hex if request_id is None else _identifier(request_id)
        body = dict(self._scope, op=op, version=1, request_id=identifier, **fields)
        return exchange(self._path, self._uid, self._timeout, body, self._max_bytes)

    def get_capabilities(self):
        caps = self._call("capabilities")[0]
        if any(caps.get(key) != value for key, value in self._scope.items()):
            raise PermissionError("capture scope changed")
        return caps

    def start_capture(self, *, request_id, ttl_ms, events_per_second, profile="baseline", budget=None):
        ceilings = {} if budget is None else budget
        allowed = {"cpu_millis", "bpf_cpu_millis", "rss_bytes", "map_bytes", "write_bytes_per_second"}
        if profile != "baseline" or not isinstance(ceilings, dict) or set(ceilings) - allowed:
            raise ValueError("unsupported profile or budget")
        ceilings = {k: _number(v, 1, (1 << 63) - 1) for k, v in ceilings.items()}
        return self._call("start-capture", _identifier(request_id), profile="baseline",
                          ttl_ms=_number(ttl_ms, 1, 300000),
                          events_per_second=_number(events_per_second, 1, (1 << 32) - 1), **ceilings)[0]

    def snapshot(self, *, request_id, before_ms, after_ms):
        return self._call("snapshot", _identifier(request_id), before_ms=_number(before_ms, 0, (1 << 32) - 1),
                          after_ms=_number(after_ms, 0, 300000))[0]

    def get_status(self, incident_id=None, *, revision=1):
        _number(revision, 1, 32)
        if incident_id is None:
            if revision != 1:
                raise ValueError("incident required for revision")
            return self._call("get-status")[0]
        return self._call("get-status", incident_id=_identifier(incident_id), revision=revision)[0]

    def cancel(self, incident_id, *, request_id, confirm=False):
        if type(confirm) is not bool:
            raise ValueError("invalid confirmation flag")
        return self._call("cancel", _identifier(request_id), incident_id=_identifier(incident_id),
                          revision=1, **({"confirm": True} if confirm else {}))[0]

    def read_result(self, incident_id, *, revision=1):
        return self._call("read-result", incident_id=_identifier(incident_id),
                          revision=_number(revision, 1, 32))[1]

    def read_index(self, incident_id, *, revision=1, cursor="", limit=64):
        if not isinstance(cursor, str) or len(cursor) > 80:
            raise ValueError("invalid cursor")
        reply = self._call("read-index", incident_id=_identifier(incident_id),
                           revision=_number(revision, 1, 32), cursor=cursor, limit=_number(limit, 1, 128))[0]
        if reply.get("state") == "published" and (
            reply.get("incident_id") != incident_id or reply.get("revision") != revision
            or not isinstance(reply.get("frames"), list) or len(reply["frames"]) > limit
            or not isinstance(reply.get("next_cursor"), str) or len(reply["next_cursor"]) > 80
            or (cursor and reply["next_cursor"] == cursor)
        ):
            raise ValueError("invalid index page")
        return reply
