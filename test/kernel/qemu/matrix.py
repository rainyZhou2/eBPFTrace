"""Acceptance rules for the pinned Ubuntu QEMU kernel families."""

import argparse
import re
from pathlib import Path

REQUIRED = {
    "sched_base", "sched_detail", "futex_sync", "pthread_lock", "pthread_rwlock",
    "pthread_spin", "pthread_cond", "block_io", "tcp_socket", "vm_fault",
    "vm_reclaim", "vm_compaction", "vm_memcg", "irq_activity",
}
DEGRADABLE = {
    "vm_numa": "missing_do_numa_page",
    "cgroup_quota": "missing_cfs_hooks",
    "bio_wait": "unverified_bio_abi",
    "nvidia_driver": "missing_nvidia_module",
    "gpu_uvm": "missing_nvidia_uvm",
    "kernel_lock": "missing_lock_contention_tracepoint",
    "page_cache": "unverified_page_cache_abi",
    "io_uring": "unverified_io_uring_abi",
    "net_epoll": "unverified_net_epoll_abi",
    "rdma_verbs": "missing_ibverbs_library",
}
PARTIAL = {
    "pthread_spin": "core/2;spin-acquire-only",
    "cgroup_quota": "cpu.stat/2;no-cfs-hook",
}
TRAMPOLINE = {"cgroup_quota", "vm_fault", "vm_numa", "bio_wait", "tcp_socket", "page_cache", "net_epoll"}

DWARF = ("Kernel.UserStackWithoutFramePointers", "Kernel.GpuWaits")
UNSUPPORTED = {"5.15": DWARF, "6.8": ()}
CASES = {
    "LinuxKernel.LoopbackSupportsSocketCookieAndReceiveTimeout",
    "LinuxKernel.CollectsRealDispatchFutexAndMutexWithScopedProbes",
    "LinuxKernel.ProbeTtlReturnsToBaselineAndRefusesStalePolicy",
    "Kernel.MultiHopChain",
    "Kernel.TraceContextAttribution",
    "Kernel.SlowEventsEmitted",
    "Kernel.BlockedListsWaitsInProgress",
    "Kernel.GpuStreamIsolation",
    "Kernel.GpuGraphLaunches",
    "Kernel.GpuLaunchTrackingStopsAboveRate",
    "Kernel.BlockedListsGpuWaitsInProgress",
    "Kernel.ZeroStackSamplingKeepsCollecting",
    "Kernel.AdaptivePolicyRunsWhileCollecting",
    *DWARF,
}


def gtest_filter(kernel):
    if kernel not in UNSUPPORTED:
        raise ValueError(f"no acceptance matrix for {kernel}")
    excluded = UNSUPPORTED[kernel]
    return "-" + ":".join(excluded) if excluded else ""


def cases(kernel):
    return CASES.difference(UNSUPPORTED[kernel])


def verify(kernel, lines):
    passed = set()
    probes = set()
    expected = REQUIRED | DEGRADABLE.keys()
    for line in lines:
        match = re.match(r"^\[ +OK \] (\S+)", line)
        if match:
            passed.add(match.group(1))
        if not line.startswith("ETRACE_PROBE "):
            continue
        fields = line.split()
        if len(fields) != 5:
            raise ValueError(f"malformed capability: {line.strip()}")
        _, name, state, version, reason = fields
        if name in probes or name not in expected:
            raise ValueError(f"duplicate or unclassified capability: {name}")
        probes.add(name)
        allowed_versions = {"core/2"}
        if name in PARTIAL:
            allowed_versions.add(PARTIAL[name])
        if name in TRAMPOLINE:
            allowed_versions.add("core/2;fentry")
        if version not in allowed_versions:
            raise ValueError(f"unexpected {name} version: {version}")
        if state == "active" and reason == "-":
            continue
        if state == "unavailable" and version == "core/2" and DEGRADABLE.get(name) == reason:
            continue
        raise ValueError(f"unexpected capability: {line.strip()}")
    missing = sorted((cases(kernel) - passed) | (expected - probes))
    if missing:
        raise ValueError("missing successful tests or capabilities: " + ", ".join(missing))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("kernel", choices=UNSUPPORTED)
    parser.add_argument("--log", type=Path)
    args = parser.parse_args()
    if args.log is None:
        print(gtest_filter(args.kernel))
        return
    with args.log.open(errors="replace") as console:
        try:
            verify(args.kernel, console)
        except ValueError as exc:
            parser.error(str(exc))
    print(f"Verified {len(cases(args.kernel))} kernel cases and {len(REQUIRED) + len(DEGRADABLE)} probe groups")


if __name__ == "__main__":
    main()
