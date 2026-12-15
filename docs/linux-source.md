# Linux causality collection

The agent can load an independent CO-RE object for typed Linux facts. Existing off-CPU profiling retains its own probes, settings and event format. Use a host PID namespace, matching host procfs and cgroup v2 mounts, kernel BTF, and permissions to load and attach tracing programs. Set `target_pid` to the positive host TGID of the workload. The agent rejects zero when `linux_events` is enabled.

## Evidence and limits

| Source | Collection | Interpretation |
|---|---|---|
| `sched_base` | Raw scheduler switch, waking, wakeup, wakeup-new, fork, exec and exit tracepoints | Successful wakeup closes the blocked interval. Switch-in closes the runnable interval. Waking records initiating context only. Incomplete or contradictory intervals remain unknown. |
| `futex_sync` | Native x86-64 and arm64 futex syscall entry and exit | Wait and wait-bitset include the outcome. Wake, PI and requeue calls are observations. The syscall path cannot verify a backing object or a mutex owner. |
| `pthread_lock` | PID-scoped libc.so.6 uprobes and return probes for mutex init, lock, unlock and destroy | A matching release requires a successful default-attribute initialization, observed acquisition by the releasing thread, successful unlock, and successful competing acquisition within the same generation. A static mutex, explicit attributes, a mid-life attach or an unsupported library leave ownership unverified. |
| `vm_reclaim` | Direct reclaim begin and end tracepoints | Per-thread outermost call duration. It can overlap a scheduler interval. |
| `block_io` | BTF-checked request issue, completion and requeue tracepoints | Queue-scoped device service with partial byte accounting. A requeue or inconsistent completion invalidates the interval. PID filtering selects the issuer. Buffered writes may issue under a worker. Thread wait attribution and merge lineage remain unknown. |
| `cgroup_quota` | CFS throttle and unthrottle kprobes where available, plus cgroup v2 cpu.max and cpu.stat deltas | Kernel hook intervals and counter deltas are candidates. Attribution to a thread needs a verified runnable placement, hierarchy and effective throttle interval. The sampler includes CPU affinity and effective cpuset when readable. |

Thread identities use the host scope, host TGID and TID, and task boot-time birth timestamp truncated to the procfs clock tick. A common host identity across SDK and agent records is required. Mutex addresses are local decoder keys. Kernel request pointers stay in BPF maps. Exported wait, lock and request identifiers use observed instance times and task or queue identities.

## Operation

Enable `linux_events` for a single job and begin with `sched_base`. Inspect the capability snapshot for each group's active state, availability reason, and prerequisites. The agent stages all links for a requested group before switching policy. Reconfiguration requires an increasing policy epoch. Optional probes expire after their TTL, capped at 300 seconds. A baseline-only policy detaches the optional links. The source clears open intervals across policy changes.

The kernel ring is 4 MiB. The two in-flight syscall and I/O maps hold up to 16,384 entries each. The decoder bounds each thread, lock, request and throttle table at 16,384 entries. Cgroup sampling polls up to 32 observed processes each second, checks up to 32 ancestors and retains up to 1,024 snapshots. Counts beyond the per-second event budget and rejected sink writes invalidate pending evidence. Coverage gaps identify the affected source and reason. A failed base attach fails startup of this explicitly enabled source. To roll back, disable Linux fact collection and remove its startup or adaptive probe settings.

## Validation

The unit tests exercise event conversion, loss, address reuse, quota parsing and incomplete observations. The repository's `make test-kernel` runs `LinuxKernel.*` with host PID visibility. These tests launch an isolated child process, observe scheduler and futex events, exercise pthread contention where the probe is available, compare process birth time against procfs, and check TTL expiry and concurrent shutdown. Successful attachment alone does not validate real throttling, reclaim or storage pressure. Validate those on an isolated workload with independent counters before relying on them for a deployment.
