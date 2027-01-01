# SPDX-License-Identifier: Apache-2.0
"""Instrument a disposable NCCL 2.29.3-1 source tree for one serialized Ring/Simple experiment."""

import argparse
import hashlib
from pathlib import Path

PINS = {
    "makefiles/version.mk": "83ba1454799542b762e6d380db18738402633a1602a1c132885cbe2859d17a1b",
    "src/device/Makefile": "58c4cddc52ef923d41c7717d613ea146b0a1aa0d146f9d5eb7e1ad05f78676aa",
    "src/device/generate.py": "cb8876004b078010091decbb7af7b176389ce6521c829400d143af6a8784e68e",
    "src/libnccl.map": "76e30937d6dc13dae84956418ffdc6b2da26830603d47a9ea93eff2bf0ec735c",
    "src/device/prims_simple.h": "1a192791b3b0efc81c184fdb6a302d71955725ba4456005f72506e18383f19a3",
    "src/device/common.cu": "4b57d534ff2aadc2287ad5025f9a656b9c75fd442a314885c79e83be70620597",
    "src/device/all_reduce.h": "99eba624b2a89198021d94c52cc5d049f49c06acee8b457a74002b7b743e607f",
}
HEADERS = ("etrace_wait.cuh", "etrace_wait_export.cuh")


def replace_once(source, anchor, replacement):
    if source.count(anchor) != 1:
        raise ValueError(f"ambiguous NCCL patch point {anchor!r}")
    return source.replace(anchor, replacement)


def instrument_wait(source):
    start = source.index("  __device__ __forceinline__ void waitPeer(")
    end = source.index("    if (flags & (Recv*RoleWaitRecv | Send*RoleWaitSend))", start)
    loop = source[start:end]
    loop = replace_once(loop, "      int spins = 0;", """      int spins = 0;
      const bool traceRecv = Recv && !isSendNotRecv && (flags & RoleWaitRecv) &&
                             nelts > 0 && etrace_wait::journal.armed != 0;
      etrace_wait::Poll poll{};""")
    load = "        connStepCache = loadStepValue(connStepPtr);"
    loop = replace_once(loop, load, """        const auto before = traceRecv ? etrace_wait::now() : 0;
        connStepCache = loadStepValue(connStepPtr);
        if (traceRecv && connStepCache < step + StepPerSlice)
          poll.failed(before, connStepCache);""")
    loop = replace_once(loop, "      }\n    }\n", """      }
      if (traceRecv) {
        const int prev = ncclShmem.channel.ring.prev;
        const bool matched = tid == 0 && index == 0 && !P2p && !isNetOffload &&
                             !(flags & Aborted) && prev >= 0 && prev < ncclShmem.comm.nRanks &&
                             conn == &ncclShmem.channel.peers[prev]->recv[0] && connStepPtr == conn->tail;
        poll.finish(step + StepPerSlice, connStepCache, nelts, matched);
      }
    }
""")
    return '#include "etrace_wait.cuh"\n' + source[:start] + loop + source[end:]


def instrument_duplex(source):
    start = source.index("  __device__ __forceinline__ void waitPeer(")
    end = source.index("    if (flags & (Recv*RoleWaitRecv | Send*RoleWaitSend))", start)
    loop = source[start:end]
    loop = replace_once(loop, "      int spins = 0;", """      int spins = 0;
      const bool trace = etrace_wait::journal.armed != 0;
      etrace_wait::Poll poll{};""")
    loop = replace_once(loop, "        connStepCache = loadStepValue(connStepPtr);", """
        const auto before = trace ? etrace_wait::now() : 0;
        connStepCache = loadStepValue(connStepPtr);
        if (trace) {
          const auto observed = connStepCache + (isSendNotRecv ? NCCL_STEPS : 0);
          if (observed < step + StepPerSlice) poll.failed(before, observed);
        }""")
    loop = replace_once(loop, "      }\n    }\n", """      }
      if (trace) {
        const auto& ring = ncclShmem.channel.ring;
        const int remote = isSendNotRecv ? ring.next : ring.prev;
        const bool matched = index == 0 && !P2p && !isNetOffload && !(flags & Aborted) &&
                             remote >= 0 && remote < ncclShmem.comm.nRanks && remote != ncclShmem.comm.rank &&
                             (isSendNotRecv
                               ? tid == 1 && (flags & RoleWaitSend) &&
                                 conn == &ncclShmem.channel.peers[remote]->send[0] && connStepPtr == conn->head
                               : tid == 0 && (flags & RoleWaitRecv) &&
                                 conn == &ncclShmem.channel.peers[remote]->recv[0] && connStepPtr == conn->tail);
        const auto value = connStepCache + (isSendNotRecv ? NCCL_STEPS : 0);
        const unsigned kind = (isSendNotRecv ? 1u : 0u) + (nelts == 0 ? 3u : 0u);
        poll.finish(step + StepPerSlice, value, nelts, matched && value >= connStepCache, kind);
      }
    }
""")
    source = source[:start] + loop + source[end:]
    start = source.index("      if (sendAcceptor) {")
    end = source.index("      if (sendProvider) {", start)
    slot = source[start:end]
    slot = replace_once(slot, "        while (slot) {\n          ptr = *slot;", """        etrace_wait::Poll exchange{};
        const bool traceSlot = etrace_wait::journal.armed != 0;
        while (slot) {
          const auto before = traceSlot ? etrace_wait::now() : 0;
          ptr = *slot;
          if (traceSlot && ptr == nullptr) exchange.failed(before, 0);""")
    slot = replace_once(slot, "          *slot = nullptr;", """          *slot = nullptr;
          if (traceSlot) {
            const bool matched = tid == 1 && index == 0 && !P2p && !isNetOffload && !(flags & Aborted) &&
                                 peer >= 0 && peer < ncclShmem.comm.nRanks && peer != ncclShmem.comm.rank &&
                                 peer == ncclShmem.channel.ring.next &&
                                 conn == &ncclShmem.channel.peers[peer]->send[0] && slot == conn->ptrExchange;
            exchange.finish(1, ptr != nullptr ? 1 : 0, 0, matched, 2);
          }""")
    return '#include "etrace_wait.cuh"\n' + source[:start] + slot + source[end:]


def observer_headers(duplex):
    headers = {name: Path(__file__).with_name(name).read_text() for name in HEADERS}
    if not duplex:
        return headers
    # Preserve the byte-identical v1 headers used by the original hardware run.
    device, export = (headers[name] for name in HEADERS)
    device = replace_once(device, "int elements, bool valid) const", "int elements, bool valid, unsigned kind = 0) const")
    device = replace_once(device, "elements <= 0 || first > last", """first > last || kind > 4 ||
            (kind <= 1 ? elements <= 0 : elements != 0) ||
            (kind == 2 && (expected != 1 || value != 1 || first != 0 || last != 0))""")
    device = replace_once(device, "row[1] = channel;", "row[1] = channel | (kind << 8);")
    device = replace_once(device, "row[3] = ncclShmem.channel.ring.prev;", """row[3] = (kind == 0 || kind == 3)
                   ? ncclShmem.channel.ring.prev : ncclShmem.channel.ring.next;""")
    export = replace_once(export, "journal.words[0] = 1;", "journal.words[0] = 2;")
    export = replace_once(export, "out[0] != 1", "out[0] != 2")
    return dict(zip(HEADERS, (device, export)))


def instrument_ring(source):
    call = "    runRing<T, RedOp, Proto>(tid, nthreads, work);"
    return replace_once(source, call, """    constexpr bool supported = std::is_same<T, float>::value &&
                               std::is_same<RedOp, FuncSum<float>>::value;
    if (tid == 0) etrace_wait::boundary(true, supported);
    runRing<T, RedOp, Proto>(tid, nthreads, work);
    if (tid == 0) etrace_wait::boundary(false, supported);""")


def patch(root, duplex=False):
    root = root.resolve(strict=True)
    if (root / "build").exists():
        raise ValueError("use a clean, disposable NCCL tree")
    sources = {}
    for name, digest in PINS.items():
        path = root / name
        if (path.resolve(strict=True) != path or not path.is_file() or path.stat().st_nlink != 1
                or path.stat().st_size > 1 << 20):
            raise ValueError(f"unexpected source path {name}")
        data = path.read_bytes()
        if hashlib.sha256(data).hexdigest() != digest:
            raise ValueError(f"uncertified NCCL source {name}")
        sources[path.name] = data.decode()
    device = root / "src/device"
    edits = {
        "prims_simple.h": (instrument_duplex if duplex else instrument_wait)(sources["prims_simple.h"]),
        "all_reduce.h": instrument_ring(sources["all_reduce.h"]),
        "common.cu": sources["common.cu"] + '\n#include "etrace_wait_export.cuh"\n',
    }
    additions = observer_headers(duplex)
    if any((device / name).exists() or (device / name).is_symlink() for name in additions):
        raise ValueError("existing wait observer")
    for name, data in additions.items():
        with (device / name).open("x") as output:
            output.write(data)
    for name, text in edits.items():
        (device / name).write_text(text)
    for name in sorted([*edits, *additions]):
        print(hashlib.sha256((device / name).read_bytes()).hexdigest(), f" src/device/{name}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--duplex", action="store_true", help="emit v2 receive, send credit and slot records")
    parser.add_argument("source", type=Path)
    args = parser.parse_args()
    patch(args.source, args.duplex)
