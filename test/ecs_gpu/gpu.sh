#!/usr/bin/env bash
set -euo pipefail
umask 077
export HOME=$PWD TMPDIR=$PWD PYTHONPATH=$PWD/sdk/framework PYTHONDONTWRITEBYTECODE=1
base=$PWD
test -z "$(nvidia-smi --query-compute-apps=pid --format=csv,noheader)"
nvcc -arch=sm_89 -O3 -Xcompiler=-fPIC -shared kernel.cu --cudart shared -o kernel.so
mkdir device
cd device
timeout -k 5 70 python3 "$base/gpu.py" peer >peer.jsonl
export CUDA_VISIBLE_DEVICES=$(nvidia-smi -i 0 --query-gpu=uuid --format=csv,noheader)
export TEST_JOB=gpulab
loader=("$base/rt/ld-linux-x86-64.so.2" --library-path "$base/rt:$LD_LIBRARY_PATH" /usr/bin/python3)
for mode in trace faults; do
    mkdir "$mode"
    (cd "$mode"; timeout -k 3 45 "${loader[@]}" "$base/gpu.py" "$mode" >steps.jsonl)
done
for cpu in 4 36 4; do
    taskset -c "$cpu" python3 "$base/gpu.py" control >>numa.jsonl
done
timeout -k 3 45 nsys profile -t cuda --sample=none --cpuctxsw=none --output=reference python3 "$base/gpu.py" control >nsys.log 2>&1 && \
    nsys stats --report cuda_gpu_kern_sum,cuda_gpu_mem_time_sum,cuda_api_sum --format csv --output . reference.nsys-rep >>nsys.log 2>&1 || echo "nsys exit $?" >nsys.status
if [[ -e reference.sqlite ]]; then unlink reference.sqlite; fi
timeout -k 3 24 nv-hostengine -n -d "$PWD/dcgm.sock" --pid "$PWD/dcgm.pid" -f "$PWD/dcgm.log" --home-dir "$PWD" >engine.log 2>&1 &
engine=$!
for n in {1..40}; do [[ -S dcgm.sock ]] && break; sleep 0.1; done
if [[ -S dcgm.sock ]]; then
    timeout -k 2 12 dcgmi dmon --host "unix://$PWD/dcgm.sock" -i 0 -e 1001,1002,1005,155,150,203 -c 22 -d 200 >dmon.log 2>&1 &
    monitor=$!
fi
timeout 12 nvidia-smi -i 0 --query-gpu=timestamp,uuid,utilization.gpu,utilization.memory,memory.used,power.draw,temperature.gpu,clocks.sm,clocks.mem,pcie.link.gen.current,pcie.link.width.current --format=csv -lms 100 >nvml.csv &
nvml=$!
timeout 20 python3 "$base/gpu.py" stress >stress.jsonl &
load=$!
sleep 0.5
python3 "$base/gpu.py" control >competitive.jsonl
wait "$load"
if [[ -n ${monitor:-} ]]; then wait "$monitor" || echo "dmon exit $?" >dcgm.status; fi
wait "$nvml" || test "$?" -eq 124
if kill -0 "$engine" 2>/dev/null; then kill -TERM "$engine"; fi
wait "$engine" || echo "engine exit $?" >engine.status
ls -lh; cat */stats.json
