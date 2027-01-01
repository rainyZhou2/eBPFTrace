#!/usr/bin/env bash
set -euo pipefail
export HOME=$PWD TMPDIR=$PWD PYTHONDONTWRITEBYTECODE=1 PYTHONPATH=$PWD/sdk/framework
ver=${1:-12.8}
case "$ver" in 12.8) out=$PWD/adapter ;; 13.0) out=$PWD/adapter13 ;; *) exit 2 ;; esac
cuda=/usr/local/cuda-$ver
export LD_LIBRARY_PATH="$cuda/lib64:$cuda/extras/CUPTI/lib64:/usr/local/nccl_cuda_$ver/lib"
make -C sdk/framework -j10 CXX="$PWD/cxx" OUT="$out" CUDA_HOME="$cuda" NCCL_HEADERS="$PWD/nccl-2.29.3-1/ext-profiler/example" cupti nccl test test-rdma
sha256sum "$out"/*.so
if [[ ${2:-} == --gpu ]]; then
    export ETRACE_TEST_LIBRARY=$out/libetrace-cupti.so ETRACE_TEST_GPU=1
    rt/ld-linux-x86-64.so.2 --library-path "$PWD/rt:$LD_LIBRARY_PATH" /usr/bin/python3 -B -m unittest discover -s test/sdk -p test_session.py -v
fi
