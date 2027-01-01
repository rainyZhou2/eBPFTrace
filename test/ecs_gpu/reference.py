# SPDX-License-Identifier: Apache-2.0
"""Isolate direct CUPTI overhead in a fresh process, without the eTrace SDK."""

import argparse
import ctypes as C
from pathlib import Path

from collectives import call
from gpu import workload


def run(kind, mode):
    if mode == "control":
        workload(mode)
        return
    adapter = C.CDLL(
        str(Path(__file__).resolve().with_name("libreference.so")), mode=C.RTLD_GLOBAL
    )
    adapter.reference_start.argtypes = [C.c_int]
    adapter.reference_stop.argtypes = []
    call(adapter.reference_start, int(kind == "activities"))
    try:
        workload(mode)
    finally:
        call(adapter.reference_stop)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("kind", choices=("device", "activities"))
    parser.add_argument("mode", choices=("control", "trace"))
    args = parser.parse_args()
    run(args.kind, args.mode)
