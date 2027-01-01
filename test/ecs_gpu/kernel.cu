#include <cuda_runtime.h>
#include <cstddef>

namespace {
__global__ void fused(float* data, std::size_t size, int repetitions) {
    auto i = blockIdx.x * blockDim.x + threadIdx.x;
    if (i < size) {
        float x = data[i];
        for (int r = 0; r < repetitions; ++r)
            x = fmaf(x, 0.99999f, 0.00001f);
        data[i] = x;
    }
}
} // namespace

extern "C" int enqueue_fused(float* data, std::size_t count, int repetitions, cudaStream_t stream) {
    if (!data || !count || count > (1u << 26) || repetitions <= 0 || repetitions > 32768)
        return cudaErrorInvalidValue;
    fused<<<(count + 255) / 256, 256, 0, stream>>>(data, count, repetitions);
    return cudaGetLastError();
}
