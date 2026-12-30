# SPDX-License-Identifier: Apache-2.0
"""CUPTI selection before the workload initializes CUDA."""

import ctypes
import json
import os
import subprocess
import sys


ABIS = {"12.8": 26, "13.0": 130001}


def select(driver, devices, available):
    if (type(driver) is not int or driver < 12080 or not isinstance(devices, list)
            or not 1 <= len(devices) <= 256 or any(type(cc) is not int or cc < 50 for cc in devices)):
        raise RuntimeError("no supported CUDA device set or driver")
    if driver >= 13000 and min(devices) >= 75 and "13.0" in available:
        return "13.0"
    if "12.8" in available:
        return "12.8"
    raise RuntimeError("CUPTI 12.8 adapter required for visible devices or driver")


def _probe():
    lib = ctypes.CDLL("libcuda.so.1")

    def check(rc):
        if rc:
            raise RuntimeError(f"CUDA driver probe failed with status {rc}")

    check(lib.cuInit(0))
    driver, count = ctypes.c_int(), ctypes.c_int()
    check(lib.cuDriverGetVersion(ctypes.byref(driver)))
    check(lib.cuDeviceGetCount(ctypes.byref(count)))
    if not 1 <= count.value <= 256:
        raise RuntimeError("unexpected number of visible CUDA devices")
    devices = []
    for ordinal in range(count.value):
        device, major, minor = ctypes.c_int(), ctypes.c_int(), ctypes.c_int()
        check(lib.cuDeviceGet(ctypes.byref(device), ordinal))
        check(lib.cuDeviceComputeCapability(ctypes.byref(major), ctypes.byref(minor), device))
        devices.append(10 * major.value + minor.value)
    return driver.value, devices


def visible_devices():
    # cuInit belongs in a separate process so the subscriber sees application initialization.
    if os.getenv("CUDA_INJECTION64_PATH"):
        raise RuntimeError("CUDA injection already configured")
    try:
        result = subprocess.run([sys.executable, "-I", "-B", os.path.abspath(__file__)],
                                stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, check=True, timeout=10)
        driver, devices = json.loads(result.stdout)
        return driver, devices
    except (OSError, subprocess.SubprocessError, ValueError, TypeError) as exc:
        raise RuntimeError("CUPTI device preflight failed") from exc


if __name__ == "__main__":
    print(json.dumps(_probe()))
