#!/usr/bin/env bash
set -euo pipefail
umask 077
export HOME=$PWD TMPDIR=$PWD PYTHONDONTWRITEBYTECODE=1 OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1
export PYTHONPATH="$PWD/tensor:$PWD/deps:$PWD/sdk/framework:$PWD/inference"
export LD_LIBRARY_PATH="$PWD/deps/cusparselt/lib:$PWD/deps/nvidia/cusparselt/lib:/usr/local/cuda-12.8/lib64:/usr/local/nccl_cuda_12.8/lib:/usr/local/cuda-12.8/extras/CUPTI/lib64"
export NCCL_SOCKET_IFNAME='=eth0' NCCL_SOCKET_FAMILY=AF_INET NCCL_DEBUG=INFO NCCL_DEBUG_SUBSYS=INIT,NET
export CUDA_HOME=/usr/local/cuda-12.8
export CUDA_VISIBLE_DEVICES="$(nvidia-smi --query-gpu=uuid --format=csv,noheader | paste -sd, -)"
test -z "$(nvidia-smi --query-compute-apps=pid --format=csv,noheader)"
[[ $1 =~ ^[01]$ && $3 =~ ^ab[a-z0-9]+$ ]]
mkdir "$3"
export NCCL_DEBUG_FILE="$PWD/$3/%p.nccl.log"
program=distributed_ab.py
options=("${@:4}")
if [[ ${4:-} == --joint ]]; then
    program=joint_training.py
    options=("${@:5}")
fi
affinity=(taskset -c 0-31,64-95)
for arg in "${@:4}"; do
    if [[ $arg == --cpu-plan || $arg == --cpu-plan=* ]]; then affinity=(); fi
done
timeout -k 8 240 "${affinity[@]}" python3 -m torch.distributed.run --nnodes=2 --nproc-per-node=8 \
    --master-addr="$2" --node-rank="$1" --master-port=35756 --max-restarts=0 \
    "$program" "$3" "${options[@]}" >"$3/launch.log" 2>&1 || { tail -n65 "$3/launch.log"; exit 1; }
tail -n15 "$3/launch.log"
