// SPDX-License-Identifier: Apache-2.0
#pragma once

#include "etrace_wait.cuh"
#include <atomic>
#include <pthread.h>
#include <time.h>

namespace etrace_wait {

__device__ Journal journal;

__global__ void calibrate(Word nonce, bool enter) {
    if (enter) {
        for (unsigned i = 0; i < headerWords; ++i)
            journal.words[i] = 0;
        journal.words[0] = 1;
        journal.words[1] = nonce;
        journal.words[14] = journal.words[15] = ~0ULL;
        journal.armed = nonce;
        journal.words[9] = now();
    } else {
        journal.words[12] = now();
        if (journal.armed != nonce)
            journal.words[4] = 1;
        journal.armed = 0;
    }
}

struct Session {
    std::atomic_flag busy = ATOMIC_FLAG_INIT;
    uint64_t token = 0, beforeLo = 0, beforeHi = 0;
    cudaStream_t stream = nullptr;
    int device = -1;
    pthread_t owner{};
};

// A single device journal belongs to this loaded NCCL image. Competing callers
// fail immediately, including re-entry from a profiling callback.
inline Session& session() noexcept {
    static Session state;
    return state;
}

struct Release {
    Session& state;
    ~Release() { state.busy.clear(); }
};

inline bool timestamp(uint64_t& value) noexcept {
    timespec when{};
    if (clock_gettime(CLOCK_REALTIME, &when) || when.tv_sec <= 0)
        return false;
    value = uint64_t(when.tv_sec) * 1000000000ULL + when.tv_nsec;
    return true;
}

inline int sample(cudaStream_t stream, uint64_t token, bool enter, uint64_t& lo, uint64_t& hi) noexcept {
    if (!timestamp(lo))
        return -4;
    calibrate<<<1, 1, 0, stream>>>(token, enter);
    cudaError_t error = cudaPeekAtLastError();
    if (error == cudaSuccess)
        error = cudaStreamSynchronize(stream);
    if (error != cudaSuccess)
        return static_cast<int>(error);
    return timestamp(hi) && hi >= lo ? 0 : -4;
}

} // namespace etrace_wait

extern "C" __attribute__((visibility("default")))
int ncclEtraceWaitBegin(uint64_t token, void* stream) noexcept {
    using namespace etrace_wait;
    if (!token || !stream)
        return -1;
    Session& state = session();
    if (state.busy.test_and_set())
        return -2;
    Release guard{state};
    if (state.token)
        return -2;
    const cudaError_t error = cudaGetDevice(&state.device);
    if (error != cudaSuccess)
        return static_cast<int>(error);
    state.stream = static_cast<cudaStream_t>(stream);
    state.owner = pthread_self();
    const int rc = sample(state.stream, token, true, state.beforeLo, state.beforeHi);
    if (!rc)
        state.token = token;
    return rc;
}

extern "C" __attribute__((visibility("default")))
int ncclEtraceWaitEnd(uint64_t token, void* stream, uint64_t* out, size_t words) noexcept {
    using namespace etrace_wait;
    if (!token || !stream || !out || words < capacity)
        return -1;
    Session& state = session();
    if (state.busy.test_and_set())
        return -2;
    Release guard{state};
    if (state.token != token || state.stream != stream || !pthread_equal(state.owner, pthread_self()))
        return -3;
    int device = -1;
    cudaError_t error = cudaGetDevice(&device);
    if (error != cudaSuccess)
        return static_cast<int>(error);
    if (device != state.device)
        return -3;
    uint64_t afterLo = 0, afterHi = 0;
    const int rc = sample(state.stream, token, false, afterLo, afterHi);
    if (rc)
        return rc;
    state.token = 0;
    error = cudaMemcpyFromSymbol(out, journal, sizeof(uint64_t) * headerWords);
    if (error != cudaSuccess)
        return static_cast<int>(error);
    if (out[0] != 1 || out[1] != token || !out[9] || out[12] <= out[9] || afterLo < state.beforeHi)
        return -4;
    out[8] = state.beforeLo;
    out[10] = state.beforeHi;
    out[11] = afterLo;
    out[13] = afterHi;
    const size_t rows = out[2] < maxRows ? static_cast<size_t>(out[2]) : maxRows;
    if (rows)
        error = cudaMemcpyFromSymbol(out + headerWords, journal, sizeof(uint64_t) * rows * rowWords,
                                     sizeof(uint64_t) * headerWords);
    return static_cast<int>(error);
}
