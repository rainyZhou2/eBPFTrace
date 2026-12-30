# SPDX-License-Identifier: Apache-2.0
"""Borrow input buffers only through synchronous ABI calls."""

import ctypes as c
import os
import stat
import threading

from .model import AnalysisError, Code, checked_int, decode, request


class Config(c.Structure):
    _fields_ = [
        ("struct_size", c.c_uint32),
        ("abi_version", c.c_uint32),
        ("max_input_bytes", c.c_uint64),
        ("max_result_bytes", c.c_uint64),
        ("max_inflight", c.c_uint32),
        ("reserved", c.c_uint32),
    ]


class Buffer(c.Structure):
    _fields_ = [("data", c.c_void_p), ("size", c.c_size_t)]


def view(data):
    return Buffer(c.cast(c.c_char_p(data), c.c_void_p), len(data))


def load_library(path):
    if path is not None and not os.path.isabs(path):
        raise ValueError("explicit library path must be absolute")
    lib = c.CDLL(path if path is not None else "libetrace_analyze.so.1")
    handle = c.c_void_p
    lib.et_abi_version.argtypes = []
    lib.et_abi_version.restype = c.c_uint32
    if lib.et_abi_version() != 1:
        raise AnalysisError(Code.UNSUPPORTED)
    for name, args in (
        ("et_ctx_create_v1", [c.POINTER(Config), c.POINTER(handle)]),
        ("et_request_create_v1", [handle, Buffer, c.POINTER(handle)]),
        ("et_analyze_fd_v1", [handle, c.c_int, c.POINTER(Buffer)]),
        ("et_analyze_bytes_v1", [handle, Buffer, c.POINTER(Buffer)]),
    ):
        fn = getattr(lib, name)
        fn.argtypes = args
        fn.restype = c.c_int32
    for name in ("et_request_cancel_v1", "et_request_release_v1", "et_ctx_release_v1", "et_buffer_free_v1"):
        fn = getattr(lib, name)
        fn.argtypes = [c.POINTER(Buffer) if name == "et_buffer_free_v1" else handle]
        fn.restype = None
    return lib


def checked(code):
    if code:
        raise AnalysisError(code)


class Analyzer:
    """Thread-safe analyzer. Each child process must construct a new instance."""

    def __init__(self, *, library=None, max_input_bytes=4 << 30, max_result_bytes=8 << 20, max_inflight=2):
        self._pid = os.getpid()
        self._condition = threading.Condition()
        self._active = 0
        self._closed = False
        self._max_input = checked_int(max_input_bytes, 4 << 30)
        self._max_result = checked_int(max_result_bytes, 8 << 20)
        self._max_inflight = checked_int(max_inflight, 64)
        cfg = Config(c.sizeof(Config), 1, max_input_bytes, max_result_bytes, max_inflight, 0)
        self._lib = load_library(library)
        self._context = c.c_void_p()
        checked(self._lib.et_ctx_create_v1(c.byref(cfg), c.byref(self._context)))

    def _check_pid(self):
        if self._pid != os.getpid():
            raise RuntimeError("recreate Analyzer after fork")

    def __enter__(self):
        self._check_pid()
        if self._closed:
            raise RuntimeError("analyzer is closed")
        return self

    def __exit__(self, *args):
        self.close()

    def close(self):
        self._check_pid()
        with self._condition:
            self._closed = True
            self._condition.wait_for(lambda: self._active == 0)
            context, self._context = self._context, None
        if context:
            self._lib.et_ctx_release_v1(context)

    def analyze_file(self, path, **options):
        self._check_pid()
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        try:
            return self.analyze_fd(fd, **options)
        finally:
            os.close(fd)

    def analyze_fd(self, fd, **options):
        self._check_pid()
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode):
            raise ValueError("a regular, seekable file is required")
        if info.st_size > self._max_input:
            raise AnalysisError(Code.LIMIT)
        return self._analyze(self._lib.et_analyze_fd_v1, fd, **options)

    def analyze_bytes(self, data, **options):
        self._check_pid()
        if not isinstance(data, bytes):
            raise TypeError("expected immutable bytes")
        if len(data) > self._max_input:
            raise AnalysisError(Code.LIMIT)
        return self._analyze(self._lib.et_analyze_bytes_v1, view(data), **options)

    def _analyze(
        self,
        function,
        source,
        *,
        mode="exact",
        input_kind="archive",
        timeout_ms=30000,
        window=None,
        target=None,
        impact=None,
        cancel=None,
    ):
        options = request(mode, input_kind, timeout_ms, window, target, impact)
        if cancel is not None and not isinstance(cancel, threading.Event):
            raise TypeError("cancel must be threading.Event")
        if cancel is not None and cancel.is_set():
            raise AnalysisError(Code.CANCELLED)
        req = c.c_void_p()
        with self._condition:
            if self._closed:
                raise RuntimeError("analyzer is closed")
            if self._active >= self._max_inflight:
                raise AnalysisError(Code.BUSY)
            checked(self._lib.et_request_create_v1(self._context, view(options), c.byref(req)))
            self._active += 1
        try:
            result = self._execute(function, req, source, cancel)
        finally:
            self._lib.et_request_release_v1(req)
            with self._condition:
                self._active -= 1
                self._condition.notify_all()
        return decode(result)

    def _execute(self, function, req, source, cancel):
        result = Buffer()
        done = threading.Event()

        def monitor():
            while not done.wait(0.01):
                if cancel.is_set():
                    self._lib.et_request_cancel_v1(req)
                    return

        watcher = None
        if cancel is not None:
            watcher = threading.Thread(target=monitor, name="etrace-cancel")
            watcher.start()
        try:
            checked(function(req, source, c.byref(result)))
            if not result.data or not 0 < result.size <= self._max_result:
                raise AnalysisError(Code.LIMIT)
            return c.string_at(result.data, result.size)
        finally:
            done.set()
            if watcher is not None:
                watcher.join()
            self._lib.et_buffer_free_v1(c.byref(result))
