// SPDX-License-Identifier: Apache-2.0
#pragma once

#include <stdint.h>

namespace etrace_wait {

using Word = unsigned long long;
static_assert(sizeof(Word) == sizeof(uint64_t), "Wait journal requires 64-bit words");
constexpr unsigned headerWords = 16;
constexpr unsigned rowWords = 12;
constexpr unsigned maxRows = 4096;
constexpr unsigned capacity = headerWords + rowWords * maxRows;

struct Journal {
    Word words[capacity];
    Word armed;
};

extern __device__ Journal journal;

__device__ __forceinline__ Word now() {
    Word tick;
    asm volatile("mov.u64 %0, %%globaltimer;" : "=l"(tick) :: "memory");
    return tick;
}

__device__ __forceinline__ void invalidate() {
    atomicExch(journal.words + 4, 1ULL);
}

// Called once per participating block, from the same lane that owns ring receive.
__device__ __forceinline__ void boundary(bool entering, bool supported) {
    if (!journal.armed)
        return;
    const int channel = ncclShmem.channelId;
    const int rank = ncclShmem.comm.rank;
    const int size = ncclShmem.comm.nRanks;
    const int prev = ncclShmem.channel.ring.prev;
    if (!supported || channel < 0 || channel >= 64 || rank < 0 || rank >= size || size < 2 ||
        prev < 0 || prev >= size || prev == rank || ncclShmem.aborted || ncclShmem.nWorks != 1) {
        invalidate();
        return;
    }
    const Word bit = 1ULL << channel;
    if (atomicOr(journal.words + (entering ? 5 : 6), bit) & bit)
        invalidate();
    if (entering) {
        atomicAdd(journal.words + 7, 1ULL);
        const Word owner = atomicCAS(journal.words + 14, ~0ULL, static_cast<Word>(rank));
        const Word ranks = atomicCAS(journal.words + 15, ~0ULL, static_cast<Word>(size));
        if ((owner != ~0ULL && owner != static_cast<Word>(rank)) ||
            (ranks != ~0ULL && ranks != static_cast<Word>(size)))
            invalidate();
    }
}

struct Poll {
    Word first = 0, last = 0, failures = 0, begin = 0, end = 0;

    // The cached tail can be stale. Only failed volatile loads are evidence.
    __device__ __forceinline__ void failed(Word before, Word value) {
        if (failures++ == 0) {
            first = value;
            begin = now();
        }
        last = value;
        end = before;
    }

    __device__ __forceinline__ void finish(Word expected, Word value, int elements, bool valid) const {
        const int channel = ncclShmem.channelId;
        if (!valid || channel < 0 || channel >= 64 || expected == 0 || value < expected ||
            ncclShmem.aborted || elements <= 0 || first > last) {
            invalidate();
            return;
        }
        const Word index = atomicAdd(journal.words + 2, 1ULL);
        if (index >= maxRows) {
            atomicAdd(journal.words + 3, 1ULL);
            return;
        }
        Word* row = journal.words + headerWords + index * rowWords;
        row[0] = journal.words[1];
        row[1] = channel;
        row[2] = ncclShmem.comm.rank;
        row[3] = ncclShmem.channel.ring.prev;
        row[4] = expected;
        row[5] = first;
        row[6] = last;
        row[7] = value;
        row[8] = failures;
        row[9] = begin;
        row[10] = failures >= 2 ? end : 0;
        row[11] = elements;
    }
};

} // namespace etrace_wait
