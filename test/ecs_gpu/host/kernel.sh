#!/bin/bash
# Reuse the existing kernel-family gate without touching the QEMU-only virtio block path.
set -euo pipefail
umask 077
unset ETRACE_QEMU_KERNEL ETRACE_STATE_STORE
export ETRACE_SCENARIO_LOCKCHAIN="$PWD/test/scenario/lockchain-amd64"
export ETRACE_SCENARIO_NOFP="$PWD/test/scenario/nofp-amd64"
export ETRACE_SCENARIO_TRACED="$PWD/traced"
export ETRACE_SCENARIO_GPU="$PWD/test/scenario/gpu-amd64"
family=$(uname -r | cut -d. -f1-2)
matrix=test/kernel/qemu/matrix.py
filter=$(python3 -B "$matrix" "$family")
if [[ -n $filter ]]; then
    export GTEST_FILTER="$filter"
else
    unset GTEST_FILTER
fi
libs=$PWD/runtime/usr/lib/x86_64-linux-gnu
"$libs/ld-linux-x86-64.so.2" --library-path "$libs" ./bin/etrace_kernel_tests --gtest_color=no 2>&1 | tee data/kernel.log
python3 -B "$matrix" "$family" --log data/kernel.log | tee data/kernel-matrix.log
