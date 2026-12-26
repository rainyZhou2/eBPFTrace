# Linux causality collection

The agent loads an independent CO-RE object for typed Linux facts. Existing off-CPU profiling retains its own probes, settings and wire format. Use a host PID namespace, matching procfs and cgroup v2 mounts, kernel BTF and tracing permissions. Set `target_pid` to the positive host TGID of the workload when enabling `linux_events`. A capability snapshot describes loaded groups and unavailable reasons. Only `sched_base` is active by default.

## Evidence and limits

| Group | Collection | Interpretation |
|---|---|---|
| `sched_base` | Raw scheduler switch, waking, wakeup, wakeup-new, fork, exec and exit | Successful wakeup ends blocking. Dispatch ends runnable queueing. The wake CPU uses the task placement when available. Waking is initiating context only. Explicit preemption and a runnable switch-out are distinct. |
| `sched_detail` | Migration, priority inheritance and cgroup movement plus switch peers | Per-CPU consecutive switch sequence, matching peer identity and birth, and unchanged placement identify a contiguous competitor. Priority is the kernel scheduler value. A PI donor is a priority observation. Missing placements and migrations suppress the match. |
| `cgroup_quota` | CFS throttle entry and return, unthrottle entry, cgroup v2 cpu.max and cpu.stat, cpuset and affinity | Throttle intervals require the kernel throttled field. Pair with `sched_detail` for verified queue overlap. Counter-only fallback and partial observations remain candidates. |
| `futex_sync` | Native x86-64 and arm64 futex and futex_waitv entry and exit | Wait, wait-bitset, vector wait, PI lock and requeued PI wait preserve outcomes. Aligned private wait/wake operations emit a per-boot salted SHA-256 `futex_word` token for `OBSERVED` correlation (`R-FUTEX-01/1`) without exposing raw user addresses or claiming lock ownership. |
| `pthread_lock` | PID-scoped libc mutex init, lock, unlock and destroy entry and return probes | A verified handoff requires successful default initialization, an observed owner, successful release and competing acquisition in the same generation. Failed unlock, static initialization, explicit attributes or mid-life attach leave ownership unverified. |
| `pthread_rwlock` | RWLock init, read lock, write lock, unlock and destroy | Multiple readers invalidate exclusive ownership. |
| `pthread_spin` | Spin init, lock, unlock and destroy | If init and unlock share a file offset, `core/2;spin-acquire-only` reports partial acquisitions without claiming ownership, release or handoff. |
| `pthread_cond` | Condition wait, timed wait, signal and broadcast | Waits invalidate tracked mutex ownership. Signal and broadcast do not prove a particular waiter resumed. |
| `vm_reclaim`, `vm_memcg`, `vm_compaction` | Paired direct reclaim, memcg reclaim and compaction tracepoints | Nested service intervals retain the initiating thread. Direct reclaim reports its outermost call. The thread cgroup is context and may differ from the charged memory owner. |
| `vm_fault`, `vm_numa` | BTF-checked handle_mm_fault and do_numa_page calls and returns | Preserve major, minor, retry, error, fallback and unknown results. A NUMA fault records the current CPU node. Missing or inline kernel functions disable the corresponding group. |
| `block_io` | Request issue, partial completion and requeue | Queue-scoped device service. An error, requeue or inconsistent completion invalidates the interval. PID filtering selects the issuer. Buffered writes can issue under a worker. |
| `bio_wait` | submit_bio_wait, bio completion and front/back merge | Synchronous calls give a thread wait. A single observed bio can also identify an issued request. Merge or missing completion prevents a verified completion marker. The wait remains opaque. |
| `irq_activity` | Nested IRQ and softirq entry and exit in target context | CPU and vector identify terminal observations. These intervals can overlap CPU execution. Interrupt context alone cannot identify the waking object. |
| `tcp_socket` | TCP sk_wait_data, retransmit and socket destruction | A wait records available socket cookie and smoothed RTT in microseconds. Retransmits are scoped to previously observed cookies under the active revision. Missing cookies leave socket identity unknown. There is no message-level dependency. |
| `nvidia_driver` | `nvidia.ko` `nvidia_unlocked_ioctl` entry and exit | Measures NVIDIA Resource Manager escape calls (`rm_alloc_memory`, `rm_control`, `rm_map_memory`, etc.) and RM lock contention overlapping thread waits (`R-GPU-RM-01/1`). Disabled cleanly with `missing_nvidia_module` when `nvidia.ko` is absent. |
| `gpu_uvm` | `nvidia-uvm.ko` `uvm_unlocked_ioctl_entry` and replayable fault bottom-half (`replayable_faults_isr_bottom_half_entry` / `uvm_gpu_service_replayable_faults`) | Captures Unified Memory ioctl operations (`migrate`, `prefetch`, `mem_map`) and GPU replayable page-fault servicing (`R-GPU-UVM-01/1`) without leaking virtual addresses. Disabled cleanly with `missing_nvidia_uvm` when UVM is absent. |
| `kernel_lock` | `lock:contention_begin` and `lock:contention_end` tracepoints | Captures kernel `mutex`, `rwsem`, `rtmutex` and `spin` contention (`R-LOCK-KERN-01/1`), identifying `mm_struct::mmap_lock` via CO-RE field offset and hashing kernel lock addresses with per-boot salt. |
| `page_cache` | Folio/page bit wait (`folio_wait_bit_common` / `unlock_page`) and `balance_dirty_pages_ratelimited` | Separates page-cache lock/read-in waits and dirty-page writeback throttling (`R-VM-02/1`) from anonymous page faults. Uses `fentry`/`fexit` trampolines when kernel BTF is available. |
| `io_uring` | `io_uring:io_uring_submit_sqe`, `io_uring_cqring_wait` and `io_uring_complete` | Correlates CQ waits with ring completions on the same salted `io_uring` instance (`R-URING-01/1`). |
| `net_epoll` | `tcp_stream_memory_free` / `sk_stream_wait_memory`, `sock_def_readable` and `epoll_wait` | Classifies send-side backpressure into `zero_window`, `cwnd_limited` or `sndbuf_full` (`R-TCP-02/1`) and binds `epoll_wait` wakeups to socket cookies when observed. |
| `rdma_verbs` | PID-scoped `libibverbs.so` `ibv_get_cq_event` and `ibv_reg_mr` entry/return uprobes | Captures completion-channel blocking waits and memory-region page-pinning latency without requiring SDK wrapper linkage. |

## Attribution boundaries

Thread identities combine host, host TGID and TID, and boot-time birth truncated to the procfs clock tick. Use the same host identity across SDK and agent facts. Cgroup identities use the kernel cgroup ID and CSS serial when available. Container IDs and Kubernetes pod UIDs from procfs are partial labels attached to scheduler facts only when the sampled cgroup inode matches. Mutex and condition addresses stay inside the local collector. Kernel request and bio pointers stay in BPF maps. Exported identities use observed operation timestamps and task or queue identities.

A verified CFS overlap requires a CFS-eligible task at both ends of a runnable interval, matching CPU placement, unchanged leaf identity and CSS serial, and a closed effective throttle on that CPU. Up to six scheduler ancestors are checked with their own generations. The most recent interval per queue is retained. A migration or cgroup move invalidates placement until the next runnable interval. Matching facts carry `cfs_rq_throttle` with decimal group and CPU separated by a colon and a generation equal to the throttle start. Simultaneous competition and quota are independent observations. The collector leaves duration attribution to the solver and keeps predecessors incomplete.

## Operation

The agent resolves default-version libc exports to executable file offsets. A missing or ambiguous export disables only its family. The legacy `pthread_sync` name requests all three families together for startup and permits all three individually in an adaptive allowlist. Capability snapshots and events identify the individual families. Use `pthread_lock` alongside `pthread_cond` for mutex handoff tracking.

Choose optional `startup_probes` or adaptive `allowed_probes` for a single job. Each requested group stages its links before the policy switch. Reconfiguration requires an increasing epoch and optional probes expire after at most 300 seconds. Baseline-only policy detaches optional links. A policy change or observed loss clears open evidence. Event budgets, rejected sink writes and inconsistent records produce coverage gaps. A failing base attach aborts startup. To roll back, disable Linux facts and remove optional probe settings.

The ring is 4 MiB. The syscall, request, bio and socket BPF tables each hold 16,384 entries. Pending throttle calls hold 4,096 entries. The decoder caps each thread, lock, request and queue table at 16,384 and limits nested service and interrupt calls to 16 per stack and 16,384 globally. Cgroup counters poll up to 32 processes each second, traverse at most 32 ancestors and retain 1,024 snapshots.

`Source::usage()` reports a snapshot of ring saturation, configured map payload capacity and cumulative program runtime from kernel program information. The poll thread refreshes this snapshot about every 250 ms. Map capacity excludes allocator, alignment and map metadata. Runtime is zero if kernel statistics are unavailable or disabled. The source never changes kernel sysctls. Treat zero runtime as potentially unavailable.

## Validation

The QEMU jobs read 4096 bytes with direct I/O from a disposable, read-only virtio disk. The Linux collector must observe a completed `block_request`. Decoder tests separately inject partial completion, requeue and delayed or duplicate completions. A failed load is retried by group. When the kernel supplies a verifier log, the capability reason identifies the rejected program and errno without copying the raw log into the event.

### QEMU acceptance

Run `make scenarios kernel-bin` on an x86-64 Linux host, then run both profiles.

```sh
test/kernel/qemu/run.sh --kernel-image ubuntu:22.04 --expect 5.15
test/kernel/qemu/run.sh --kernel-image ubuntu:24.04 --expect 6.8
```

The [acceptance matrix](../test/kernel/qemu/matrix.py) selects the tests and checks the guest's post-activation `ETRACE_PROBE` records. Both profiles require all 24 groups to be reported exactly once. Trampoline-capable groups (`cgroup_quota`, `vm_fault`, `vm_numa`, `bio_wait`, `tcp_socket`, `page_cache`, `net_epoll`) report `core/2;fentry` when attached via BTF `fentry`/`fexit` and `core/2` on kprobe fallback. Missing test results, unknown groups, unapproved degradation and skipped tests fail CI. Omitting `--expect` permits a custom diagnostic filter and bypasses matrix validation.

| Scope | Acceptance criteria |
| --- | --- |
| Both kernels | 14 core groups must activate. Hardware/ABI-dependent groups (`vm_numa`, `cgroup_quota`, `bio_wait`, `nvidia_driver`, `gpu_uvm`, `kernel_lock`, `page_cache`, `io_uring`, `net_epoll`, `rdma_verbs`) must either activate or report their approved unavailable reason listed in `matrix.py`. |
| Partial modes | A shared spin init/unlock address allows acquisition evidence only. A quota sampler without CFS hooks reports counters only. Neither mode establishes a causal handoff. |
| 5.15 | The kernel lacks `bpf_loop`. Only `Kernel.UserStackWithoutFramePointers` and `Kernel.GpuWaits` are excluded. |
| 6.8 | All tests must pass, including both DWARF cases. |

An active probe proves attachment. Event assertions cover the workload paths below. The GPU scenarios use fixture libraries and do not validate physical GPUs.

The `LinuxKernel.*` tests use a child workload and loopback TCP under the host PID namespace. They check dispatch, futex timeout, available pthread operations, minor faults, socket waits, identity, probe expiry and concurrent shutdown. The [isolated pressure benchmark](../benchmark/linux/README.md) records independent cgroup counters, overhead and evidence coverage. Only exercise privileged probes on a controlled host. Validate kernel-specific fallback, reclaim, actual bio completion and network loss on the target deployment before relying on those paths.

### Automatic probe selection

The solver scopes Linux gaps to the host that supplied the evidence. A runnable interval without CPU placement can request `sched_detail`. A missing lock release needs a known mutex, reader/writer or spin family. Host-side CUDA synchronization without a verified device prefix (`cuda_sync`) or unmatched `nvidia_device` / `gpu_uvm_domain` evidence requests `nvidia_driver` and `gpu_uvm`. Unmatched `mmap_lock` waits or `VM_FAULT_RETRY` faults request `kernel_lock`. Major page faults and unmatched folio/page-cache waits request `page_cache`. Unmatched `io_uring` waits request `io_uring`, send-buffer / `epoll_wait` stalls without socket cookies request `net_epoll`, and unmatched RDMA completion waits request `rdma_verbs`. Ambiguous legacy lock gaps remain visible. Condition variables and acquisition-only spin probes cannot supply release evidence. Condition, fault, NUMA, compaction, memcg and interrupt probes remain available for explicit configuration. The legacy `pthread_sync` configuration still expands to the three optional pthread groups.

The agent recomputes dependencies and cost with its current allowlist and remaining TTL. If the proposed sources, gaps or cost change, it declines the assignment. Disable adaptive capture to roll back while continuing baseline collection.

The BIO check associates two local service intervals by generation and completion token. A synchronous wait additionally requires a unique request, matching transfer bytes and a completion marker inside the wait. Both forms produce an observation with both event references. A partial external slice cannot establish uniqueness. In a resident oversized window the solver also checks omitted rows for a competing BIO. The agent enables block service before BIO waiting. Runqueue quota tracking depends on placement tracking. A counter-only quota source does not claim it can match an exact queue.

The graph shows local socket retransmission, same-thread nested memory service, IRQ and migration intersections as context. They contribute no additional serial duration. Condition wait outcomes remain separate from signal ownership. Under edge pressure the solver retains thread predecessors ahead of optional observations.

### Budget enforcement

`causality.require_bpf_measurement` defaults to false. Observe `etrace_agent_bpf_runtime_known` before turning it on. The agent reads kernel accounting without changing it. The runtime ratio requires two increasing sample times, readable program counters, enabled accounting and a nondecreasing runtime sum. The existing telemetry scalar uses −1 for unknown, displayed as unknown by the UI. With enforcement enabled a missing measurement denies expansion and withdraws targeted probes. Baseline collection continues. Queue, process, map, export and kill-switch limits apply independently.

The agent rechecks pressure after polling. A rejected policy triggers up to two baseline attempts per source with higher epochs. An unresolved rollback blocks further expansion for the maximum TTL. The source retains its own expiry. Inspect `probe_reconfiguration_failed`, `probe_withdrawal_failed`, actual active sources and probe state together. Disable adaptive mode and remove automatic triggers to roll back to static collection. `etrace_agent_fact_payload_bytes_total` counts acknowledged payload bytes and excludes transport framing.
