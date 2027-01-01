#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
set -euo pipefail
umask 077
base=$(cd "$(dirname "$0")" && pwd)
export HOME=$PWD TMPDIR=$PWD PYTHONDONTWRITEBYTECODE=1 PYTHONNOUSERSITE=1
export PYTHONPATH="$PWD/sdk/framework:$PWD/vllm-python:$PWD/tensor:$PWD/deps"
export LD_LIBRARY_PATH="$PWD/deps/cusparselt/lib:$PWD/deps/nvidia/cusparselt/lib:/usr/local/cuda-12.8/lib64:/usr/local/nccl_cuda_12.8/lib:/usr/local/cuda-12.8/extras/CUPTI/lib64"
export CUDA_HOME=/usr/local/cuda-12.8 PATH="/usr/local/cuda-12.8/bin:$PWD/vllm-python/bin:$PATH"
export HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 HF_HUB_DISABLE_TELEMETRY=1
export VLLM_NO_USAGE_STATS=1 VLLM_DO_NOT_TRACK=1 DO_NOT_TRACK=1
export VLLM_USE_V1=1 VLLM_ENABLE_V1_MULTIPROCESSING=0 VLLM_WORKER_MULTIPROC_METHOD=spawn
export VLLM_HOST_IP=127.0.0.1 OMP_NUM_THREADS=2
if [[ ${1:-} == --deepseek ]]; then
    shift
    exec timeout --kill-after=15s 900s python3 -B "$base/deepseek.py" "$@"
fi
exec timeout --kill-after=10s 300s python3 -B "$base/runner.py" "$@"
