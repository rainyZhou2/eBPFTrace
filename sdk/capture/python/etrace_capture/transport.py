import array
import fcntl
import json
import os
import socket
import stat
import struct
import time

_LIMIT = 65536
_PEER = struct.Struct("=iII")
_LENGTH = struct.Struct("!I")


class ControlError(Exception):
    def __init__(self, code, message):
        self.code = code
        super().__init__(message)


def _unique(pairs):
    value = {}
    for key, item in pairs:
        if key in value:
            raise ValueError("duplicate control field")
        value[key] = item
    return value


def _decode(raw, flags):
    if flags & (socket.MSG_TRUNC | socket.MSG_CTRUNC) or len(raw) <= 4 or _LENGTH.unpack_from(raw)[0] != len(raw) - 4:
        raise ValueError("invalid control frame")
    reply = json.loads(raw[4:].decode(), object_pairs_hook=_unique)
    if not isinstance(reply, dict) or type(reply.get("code")) is not int:
        raise ValueError("invalid response code")
    if reply["code"]:
        raise ControlError(reply["code"], reply.get("error", "control request failed"))
    return reply


def _receive(conn, incident, limit, revision=1):
    fds = array.array("i")
    data, ancillary, flags, _ = conn.recvmsg(_LIMIT + 4, socket.CMSG_SPACE(2 * fds.itemsize), socket.MSG_CMSG_CLOEXEC)
    try:
        for level, kind, value in ancillary:
            if (level, kind) == (socket.SOL_SOCKET, socket.SCM_RIGHTS):
                fds.frombytes(value)
        reply = _decode(data, flags)
        if not incident or reply.get("state") != "published":
            if fds:
                raise ValueError("unexpected control descriptor")
            return reply, None
        if len(fds) != 1 or reply.get("incident_id") != incident or type(reply.get("revision")) is not int or reply["revision"] != revision:
            raise ValueError("result scope mismatch")
        fd = fds[0]
        mode = fcntl.fcntl(fd, fcntl.F_GETFL)
        st = os.fstat(fd)
        if mode & (os.O_ACCMODE | os.O_PATH) or not stat.S_ISREG(st.st_mode) or not 0 < st.st_size <= limit:
            raise ValueError("invalid result file")
        result = os.fdopen(fd, "rb")
        fds.pop()
        return reply, result
    finally:
        for fd in fds:
            os.close(fd)


def exchange(path, uid, timeout, request, max_bytes):
    body = json.dumps(request, allow_nan=False, separators=(",", ":")).encode()
    if not 0 < len(body) <= _LIMIT:
        raise ValueError("oversize request")
    deadline = time.monotonic() + timeout

    def remaining():
        seconds = deadline - time.monotonic()
        if seconds <= 0:
            raise TimeoutError("local control timeout")
        return seconds

    st = os.lstat(path)
    if not stat.S_ISSOCK(st.st_mode) or st.st_mode & 0o007 or st.st_uid != uid:
        raise PermissionError("untrusted control socket")
    with socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as conn:
        conn.settimeout(remaining())
        conn.connect(path)
        pid, peer_uid, _ = _PEER.unpack(conn.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, _PEER.size))
        if pid <= 0 or peer_uid != uid:
            raise PermissionError("unexpected control peer")
        conn.settimeout(remaining())
        if conn.send(_LENGTH.pack(len(body)) + body, socket.MSG_NOSIGNAL) != len(body) + 4:
            raise OSError("short control write")
        conn.settimeout(remaining())
        expected = request["incident_id"] if request["op"] == "read-result" else None
        return _receive(conn, expected, max_bytes, request.get("revision", 1))
