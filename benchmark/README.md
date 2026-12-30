# Benchmarks

- [causality](causality/README.md) covers Linux scheduler and futex capture costs and held-out delay prediction.
- [overhead](overhead/README.md): real off-CPU capture overhead on a pthread mutex/futex workload.
- [diagnosis](diagnosis/README.md) compares preregistered windows and reports missing, failed and skipped runs separately.
- [fleet](fleet/README.md) measures two independent jobs against an open-loop schedule or a saturated sender. Its [window report](fleet/window-20261229.json) tracks distributed graph revisions, queue pressure, fault recovery, worker concurrency and ClickHouse migration checks by build.
- [nccl](nccl/README.md) records a historical single-host measurement on four V100-SXM2-32GB GPUs. All 90 qualifying collective waits of at least 10 ms matched the host stack label. All 24 pure GEMM controls lacked that label. The report does not pin a build or provide the raw device traces needed to reproduce cross-stream overlap. Multi-host blocking, exposed wait and recoverable time remain unverified.

Names used in the off-CPU and NCCL reports include `baseline` (no eTrace), `etrace` (with eTrace), `raw wait rate`, `accepted event rate`, `ring-buffer drops`, `queue saturation`, and the `nccl*` collective names.
