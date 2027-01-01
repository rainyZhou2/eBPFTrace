// SPDX-License-Identifier: Apache-2.0
// CPU-only ABI checks. The caller substitutes the PTX clock and kernel launch syntax.
#include <array>
#include <cassert>
#include <cstdint>
#include <cstring>
#include <thread>

using Word = unsigned long long;
using cudaStream_t = void*;
using cudaError_t = int;
constexpr int cudaSuccess = 0;
struct {
	int channelId = 1, aborted = 0, nWorks = 1;
	struct {
		int rank = 1, nRanks = 2;
	} comm;
	struct {
		struct {
			int prev = 0, next = 2;
		} ring;
	} channel;
} ncclShmem;

Word timer = 0;
Word atomicExch(Word* field, Word value) {
	const auto previous = *field;
	*field = value;
	return previous;
}
Word atomicAdd(Word* field, Word value) {
	return atomicExch(field, *field + value);
}
Word atomicOr(Word* field, Word value) {
	return atomicExch(field, *field | value);
}
Word atomicCAS(Word* field, Word expected, Word value) {
	return *field == expected ? atomicExch(field, value) : *field;
}
int cudaGetDevice(int* device) {
	*device = 0;
	return 0;
}
int cudaPeekAtLastError() {
	return 0;
}
int cudaStreamSynchronize(cudaStream_t stream) {
	assert(stream);
	return 0;
}
template <typename Object>
int cudaMemcpyFromSymbol(uint64_t* out, const Object& source, size_t bytes, size_t offset = 0) {
	assert(bytes <= sizeof(source) && offset <= sizeof(source) - bytes);
	std::memcpy(out, reinterpret_cast<const unsigned char*>(&source) + offset, bytes);
	return 0;
}

#define __device__
#define __global__
#define __forceinline__ inline
#include "etrace_wait_export.cuh"

int main() {
	using namespace etrace_wait;
	std::array<uint64_t, capacity> output{};
	static_assert(capacity == 16 + 4096 * 12, "ABI changed");
	void* stream = &output;
	auto begin = [&](uint64_t id) { return ncclEtraceWaitBegin(id, stream); };
	auto end = [&](uint64_t id) { return ncclEtraceWaitEnd(id, stream, output.data(), output.size()); };
	assert(begin(0) == -1 && begin(3) == 0 && begin(4) == -2);
	assert(end(4) == -3);
	assert(ncclEtraceWaitEnd(3, stream, output.data(), output.size() - 1) == -1);
	std::thread wrong_owner([&] { assert(end(3) == -3); });
	wrong_owner.join();

	boundary(true, true);
	Poll{}.finish(2, 2, 1024, true);
	Poll one{};
	one.failed(now(), 2);
	one.finish(4, 4, 1024, true);
	Poll several{};
	several.failed(now(), 3);
	several.failed(now(), 4);
	several.failed(now(), 5);
	several.finish(6, 7, 2048, true);
	boundary(false, true);
	ncclShmem.channelId = 63;
	boundary(true, true);
	Poll{}.finish(2, 3, 1024, true);
	boundary(false, true);

	assert(end(3) == 0 && end(3) == -3);
	assert(output[0] == TEST_VERSION && output[1] == 3 && output[2] == 4 && !output[3] && !output[4]);
	assert(output[5] == ((1ULL << 63) | 2) && output[5] == output[6] && output[7] == 2);
	assert(output[8] <= output[10] && output[10] <= output[11] && output[11] <= output[13]);
	assert(output[14] == 1 && output[15] == 2);
	const uint64_t* row = output.data() + headerWords;
	assert(!row[8] && !row[9] && !row[10]);
	row += rowWords;
	assert(row[8] == 1 && row[9] && !row[10]);
	row += rowWords;
	assert(row[0] == 3 && row[1] == 1 && row[2] == 1 && row[3] == 0 && row[4] == 6 && row[5] == 3);
	assert(row[6] == 5 && row[7] == 7 && row[8] == 3 && row[11] == 2048);
	assert(output[9] < row[9] && row[9] < row[10] && row[10] < output[12]);
	assert(begin(9) == 0);
	boundary(true, true);
	boundary(true, true);
	assert(end(9) == 0 && output[4] && !output[2] && !output[6]);
	assert(begin(10) == 0);
	for (size_t i = 0; i < maxRows + 3; ++i)
		Poll{}.finish(2, 2, 512, true);
	assert(end(10) == 0 && output[2] == maxRows + 3 && output[3] == 3 && !output[4]);
	assert(begin(11) == 0);
	Poll{}.finish(8, 7, 1024, true);
	assert(end(11) == 0 && !output[2] && output[4]);
	assert(begin(12) == 0);
	ncclShmem.aborted = 1;
	boundary(true, true);
	assert(end(12) == 0 && !output[5] && output[4]);
#if TEST_VERSION == 2
	ncclShmem.aborted = 0;
	ncclShmem.comm.nRanks = 3;
	assert(begin(13) == 0);
	boundary(true, true);
	Poll slot{};
	slot.failed(now(), 0);
	slot.failed(now(), 0);
	slot.finish(1, 1, 0, true, 2);
	Poll send{};
	send.failed(now(), 8);
	send.failed(now(), 9);
	send.finish(10, 10, 1024, true, 1);
	Poll{}.finish(12, 12, 0, true, 4);
	Poll{}.finish(6, 6, 0, true, 3);
	boundary(false, true);
	assert(end(13) == 0 && !output[4] && output[2] == 4);
	row = output.data() + headerWords;
	assert(row[1] == (63 | 2 << 8) && row[3] == 2 && !row[11]);
	assert(row[4] == 1 && !row[5] && !row[6] && row[7] == 1 && row[8] == 2 && row[9] < row[10]);
	row += rowWords;
	assert(row[1] == (63 | 1 << 8) && row[3] == 2 && row[11] == 1024);
	assert(row[4] == 10 && row[5] == 8 && row[6] == 9 && row[7] == 10);
	row += rowWords;
	assert(row[1] == (63 | 4 << 8) && row[3] == 2 && !row[11]);
	row += rowWords;
	assert(row[1] == (63 | 3 << 8) && !row[3] && !row[11]);
	assert(begin(14) == 0);
	Poll{}.finish(1, 2, 0, true, 2);
	Poll{}.finish(1, 1, 1024, true, 3);
	Poll{}.finish(1, 1, 0, true, 1);
	Poll{}.finish(1, 1, 0, true, 5);
	assert(end(14) == 0 && !output[2] && output[4]);
#endif
}
