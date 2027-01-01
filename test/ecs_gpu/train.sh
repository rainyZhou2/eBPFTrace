#!/usr/bin/env bash
set -euo pipefail
umask 077
export HOME=$PWD TMPDIR=$PWD PYTHONDONTWRITEBYTECODE=1 OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1
export PYTHONPATH=$PWD/tensor:$PWD/deps:$PWD/sdk/framework:$PWD/inference
export LD_LIBRARY_PATH=$PWD/deps/cusparselt/lib:$PWD/deps/nvidia/cusparselt/lib:/usr/local/cuda-12.8/lib64:/usr/local/nccl_cuda_12.8/lib:/usr/local/cuda-12.8/extras/CUPTI/lib64
export NCCL_SOCKET_IFNAME='=eth0' NCCL_SOCKET_FAMILY=AF_INET NCCL_DEBUG=INFO NCCL_DEBUG_SUBSYS=INIT,NET
export CUDA_HOME=/usr/local/cuda-12.8
export CUDA_VISIBLE_DEVICES="$(nvidia-smi --query-gpu=uuid --format=csv,noheader | paste -sd, -)"
node=$1
read -r master <<< "$2"
[[ $node =~ ^[01]$ ]] || exit 2
run() {
    local mode=$1 hosts=$2 width=$3 port=$4
    local out="trainproof/$mode$((hosts*width))"
    test -z "$(nvidia-smi --query-compute-apps=pid --format=csv,noheader)" || { echo busy; return 2; }
    mkdir "$out"
    export NCCL_DEBUG_FILE="$PWD/$out/%p.nccl.log"
    timeout -k 6 135 python3 -m torch.distributed.run --nnodes="$hosts" --nproc-per-node="$width" \
        --master-addr="$master" --node-rank="$node" --master-port="$port" --max-restarts=0 \
        train.py "$mode" "$out" >"$out/launch.log" 2>&1
    echo "$out done"
}
mkdir trainproof
run ddp 2 8 35746
run fsdp 2 8 35747
if [[ $node == 0 ]]; then
    master=127.0.0.1
    run single 1 1 35748
    run ddp 1 8 35749
fi
