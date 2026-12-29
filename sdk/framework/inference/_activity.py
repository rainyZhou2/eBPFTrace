# SPDX-License-Identifier: Apache-2.0
"""Submission identities observed by the active in-process CUPTI subscriber."""

import ctypes
import os


class _Scope(ctypes.Structure):
    _fields_ = [("context", ctypes.c_uint32), ("stream", ctypes.c_uint32),
                ("generation", ctypes.c_uint64), ("session", ctypes.c_char * 33),
                ("device_uuid", ctypes.c_char * 33)]


class _Activity:
    def __init__(self, lib):
        self.begin = lib.etrace_activity_submission_begin
        self.begin.argtypes = []
        self.begin.restype = ctypes.c_uint64
        self._end = lib.etrace_activity_submission_end
        self._end.argtypes = [ctypes.c_uint64, ctypes.POINTER(_Scope)]
        self._end.restype = ctypes.c_int

    def end(self, token):
        scope = _Scope()
        status = self._end(token, ctypes.byref(scope))
        if status == 1:
            return None
        if status:
            raise ValueError("lost CUPTI submission identity")
        return (scope.device_uuid.decode("ascii"), scope.session.decode("ascii"),
                scope.context, scope.stream, scope.generation)


def open_activity():
    for name in ("CUDA_INJECTION64_PATH", "ETRACE_CUPTI_LIBRARY"):
        path = os.environ.get(name, "")
        if os.path.isabs(path) and hasattr(os, "RTLD_NOLOAD"):
            try:
                return _Activity(ctypes.CDLL(path, mode=os.RTLD_NOLOAD))
            except (AttributeError, OSError):
                continue
    return None
