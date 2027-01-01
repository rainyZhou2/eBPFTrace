# Scoped host acceptance

The programs here exercise the Linux eTrace Agent, recorder and offline CLI. Use a fresh, dedicated, root-owned directory with mode 0700 on an authorized x86_64 host. The eTrace CLI must match the tested Git revision. Keep the source tree layout below the private directory. Each case creates a fresh results folder. Use separate directories for retries and retain failures. Test only on machines without an existing system eTrace Agent. No production or remote service credentials are required.

## Prepare the private directory

Build the full Linux `etrace` and `etrace_kernel_tests` using `make build kernel-bin scenarios` on the matching architecture. Alternatively, obtain the corresponding `etrace-linux-amd64` and `kernel-tests-amd64` ZIPs from a repository CI run whose `head_sha` matches `git rev-parse HEAD`. Verify the two ZIP SHA-256 digests against GitHub artifact metadata before extraction. Keep the original executables and record their checksums. The `kernel-tests-amd64` archive includes controlled GPU API fixtures. Those tests exercise uprobe mechanics without using CUDA hardware.

From the project root copy these files to the working directory with their relative paths preserved.

```sh
tar czf host-inputs.tgz benchmark/overhead/local.py benchmark/overhead/timestamp.c \
  benchmark/diagnosis/assurance.py benchmark/diagnosis/multihost/evidence_binding.py \
  test/scenario/lockchain.c test/kernel/qemu/matrix.py test/e2e/local/run.sh test/e2e/local/host_budget.py \
  sdk/capture/python/etrace_capture/__init__.py sdk/capture/python/etrace_capture/transport.py test/ecs_gpu/host
```

The following commands assume the same isolated glibc loader as the Ubuntu 22.04 L20 run. Check the archive against the Ubuntu-signed Noble release. Skip the wrapper if the host is natively compatible and point commands at that build.

```sh
set -eu
umask 077
mkdir runtime data
tar xzf host-inputs.tgz
python3 -m zipfile -e etrace.zip .
python3 -m zipfile -e kernel.zip .
curl --proto '=https' --proto-redir '=https' -fsSL --max-time 90 \
  https://archive.ubuntu.com/ubuntu/pool/main/g/glibc/libc6_2.39-0ubuntu8_amd64.deb -o runtime/libc6.deb
echo 'af36c7ac770770fe3d3c10e85d6bc538e76e57570ba7db7d397fb9f654783ef3  runtime/libc6.deb' | sha256sum -c -
dpkg-deb -x runtime/libc6.deb runtime
cp test/ecs_gpu/host/etrace test/ecs_gpu/host/traced test/ecs_gpu/host/isolated.sh .
chmod 700 etrace traced isolated.sh etrace-linux-amd64 bin/etrace_kernel_tests test/scenario/*-amd64
./etrace version
python3 -B -m unittest discover -s test/ecs_gpu/host
```

## Exercise Linux BTF and userspace

Select idle CPUs designated for this workload. The mount namespace isolates eTrace lockfiles under the private working directory. All arms use that same lock directory. Existing host-wide eTrace locks cause refusal. The repository local end-to-end suite also runs in a new network namespace with no external networking. Do not enable global BPF stats for this suite. Missing BPF timing and invocation counts remain unmeasured.

```sh
host_run() { ./isolated.sh taskset -c 56-59 timeout -k 30 900 "$@"; }
host_run bash test/ecs_gpu/host/kernel.sh
host_run bash test/ecs_gpu/host/offline.sh bash test/e2e/local/run.sh "$PWD/etrace"
taskset -c 56-59 timeout 300 bash test/ecs_gpu/host/fio-build.sh
host_run bash test/ecs_gpu/host/fio.sh
taskset -c 56-59 timeout 150 bash test/ecs_gpu/host/perf.sh
./isolated.sh taskset -c 56 timeout 30 python3 -B test/ecs_gpu/host/numa.py >data/numa.json
mkdir data/control
printf xq | host_run python3 -B test/ecs_gpu/host/workload.py data/control >data/control/timeline.json
host_run python3 -B test/ecs_gpu/host/pairs.py ./etrace data/modes --standard 1 --other 1
host_run python3 -B test/ecs_gpu/host/budget.py ./etrace data/maps data/modes/lockchain
host_run python3 -B test/ecs_gpu/host/faults.py ./etrace data/stress
host_run python3 -B test/ecs_gpu/host/faults.py ./etrace data/focused --focused
host_run python3 -B test/ecs_gpu/host/faults.py ./etrace data/restart --lockchain data/modes/lockchain
host_run python3 -B test/ecs_gpu/host/safeguards.py ./etrace data/guards data/modes/lockchain
host_run python3 -B test/ecs_gpu/host/pairs.py ./etrace data/standard --standard 30
python3 -B test/ecs_gpu/host/review.py --pairs data/modes data/standard --faults data/stress
python3 -B test/ecs_gpu/host/review.py --faults data/focused
for sample in stress focused; do python3 -B test/ecs_gpu/host/raw_evidence.py "data/$sample"; done
python3 -B test/ecs_gpu/host/charts.py --pairs data/standard --faults data/stress
```

The acceptance configuration reserves 96 MiB for off-CPU only and 192 MiB when the budget is split with Linux probes. Results are scoped to these explicit caps. The fixture uses three pthreads and a 40 ms timer. The trial duration excludes two seconds of warmup. The fixed seed shuffles paired blocks with balanced order across an even number of pairs. Each arm starts a new target and each instrumented arm starts a new PID-scoped Agent. The two separate outcomes are the mean paired proportional throughput loss and P99 latency growth. Positive values are regressions. Confidence limits use 5,000 paired percentile bootstrap replicates. Fewer than 30 pairs remain inconclusive. Check event counts, gap counters, throttling, runtime availability and the actual active profile before drawing conclusions. A short mode smoke run and the full standard run are distinct experiments.

`minimum` and `standard` sample off-CPU profiles at 1% and 10%. `tiered` adds the Linux scheduler and futex probes. `adaptive` asks the Agent to escalate on a 15 ms wait, subject to the production guardrails. Only an observed plan activation counts as pursuit. `deep` requests six Linux detail probe groups, 100% stack sampling and four wakeup hops. `blackbox` pins a one-second pre/post window and verifies the published archive. The controlled faults, PID statistics and fio runs are outside the overhead benchmark. fio performs CRC32C readback and exercises a single private file at two submitted queue depths with a 32 MiB/s cap. The private perf tool records just its own target command and children. NUMA checks pin a single CPU and read back every mapped page before and after each copy interval. No raw block device, global cache eviction, NIC settings or real GPU faults are used.

The focused repeat requests 100% off-CPU sampling with a 2 ms minimum block and no Linux detail probes. Compare it separately from the deep run. `review.py` checks only evidence exposed in the CLI's selected diagnosis windows. `raw_evidence.py` checks the raw closed waits from the archive and must agree with both CLI profile totals. The latter is not a measure of root-cause accuracy. In both cases a lock match needs the same PID/TID, exactly one candidate, and at least 90% overlap of both intervals after aligning to the measured phase wall time.

Retain `data`, the verification manifest, source revision, and the input checksums in a private evidence store. Check the data against the remote manifest before deleting the uniquely named staging directory. Hostnames, process identities and timestamps need de-identification before publication.
