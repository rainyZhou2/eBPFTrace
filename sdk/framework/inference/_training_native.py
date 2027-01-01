# SPDX-License-Identifier: Apache-2.0
"""In-process delivery of validated distributed training boundaries."""

import importlib.machinery
import importlib.util
import json
import os
import stat
import threading


def _library(path):
    path = os.fspath(path)
    if not isinstance(path, str) or not os.path.isabs(path):
        raise ValueError("expected an absolute training library path")
    info = os.stat(path, follow_symlinks=False)
    if not stat.S_ISREG(info.st_mode) or info.st_uid not in (0, os.geteuid()) or info.st_mode & 0o022:
        raise ValueError("unsafe training library")
    path = os.path.realpath(path, strict=True)
    directory = os.path.dirname(path)
    while directory != "/":
        parent = os.stat(directory, follow_symlinks=False)
        if (parent.st_uid not in (0, os.geteuid()) or
                (parent.st_mode & 0o022 and not parent.st_mode & stat.S_ISVTX)):
            raise ValueError("unsafe training library directory")
        directory = os.path.dirname(directory)
    spec = importlib.util.spec_from_file_location("_etrace_training", path)
    if spec is None or not isinstance(spec.loader, importlib.machinery.ExtensionFileLoader):
        raise ValueError("unsupported training library")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class TrainingStream:
    """Own one native queue and two independent provider sequences for one callback lifetime."""

    def __init__(self, path, sender, template, capacity):
        self._lib = _library(path)
        config = dict(path=sender.path, job=sender.job, host=sender.host, clock_error_ns=sender.error,
                      capacity=capacity, receipts=sender._heartbeat is not None, phase=template,
                      observation=dict(observation=dict(kind="STEP", end={})))
        encoded = json.dumps(config, separators=(",", ":"), allow_nan=False).encode()
        self._lock = threading.Lock()
        self._handle = self._lib.open(encoded)

    def bind(self, callbacks, phase, ordinary):
        completed = phase == "STEP"
        submit = self._lib.push
        handle = self._handle
        observed = callbacks._observed.get
        binding = callbacks._cuda.get

        def emit(step, begin_ns, end_ns):
            if callbacks._closed:
                raise RuntimeError("training callbacks closed")
            if observed() or binding():
                ordinary(step, begin_ns, end_ns)
                return
            if not submit(handle, completed, step, begin_ns, end_ns):
                with callbacks._ready:
                    callbacks.dropped += 1

        return emit

    def close(self, callbacks, timeout):
        with self._lock:
            if self._handle is None:
                return
            handle, self._handle = self._handle, None
            _, failures, receipts, sequences, cancelled = self._lib.close(handle, int(timeout * 1000))
            callbacks.delivery_errors += failures
            callbacks.dropped += cancelled
            sender = callbacks._sender
            with sender._lock:
                sender.sequence += sequences
                sender.dropped += failures
                sender.receipt_errors += receipts
            if cancelled:
                raise TimeoutError("training stream shutdown timed out")
