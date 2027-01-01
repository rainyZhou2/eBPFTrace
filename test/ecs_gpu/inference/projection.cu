// SPDX-License-Identifier: Apache-2.0
#include <cuda_bf16.h>
#include <cuda_runtime.h>
#include <cublas_v2.h>
#include <nccl.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <charconv>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

namespace {
constexpr int max_ranks = 8;
constexpr int max_tokens = 128;
using Weight = __nv_bfloat16;
using Clock = std::chrono::steady_clock;

void check(cudaError_t status, const char* operation) {
	if (status != cudaSuccess)
		throw std::runtime_error(std::string(operation) + ": " + cudaGetErrorString(status));
}

void check(cublasStatus_t status, const char* operation) {
	if (status != CUBLAS_STATUS_SUCCESS)
		throw std::runtime_error(std::string(operation) + ": " + cublasGetStatusString(status));
}

void check(ncclResult_t status, const char* operation) {
	if (status != ncclSuccess)
		throw std::runtime_error(std::string(operation) + ": " + ncclGetErrorString(status));
}

void release(int status, const char* operation) noexcept {
	if (status)
		std::fprintf(stderr, "%s failed during cleanup (%d)\n", operation, status);
}

int number(std::string_view text) {
	int value = 0;
	const auto end = text.data() + text.size();
	const auto result = std::from_chars(text.data(), end, value);
	if (result.ec != std::errc() || result.ptr != end || value < 0)
		throw std::invalid_argument("expected a nonnegative integer");
	return value;
}

std::vector<Weight> load(const char* file, int hidden) {
	std::ifstream input(file, std::ios::binary | std::ios::ate);
	const std::size_t count = static_cast<std::size_t>(hidden) * hidden;
	const auto bytes = static_cast<std::streamsize>(count * sizeof(Weight));
	if (!input || input.tellg() != bytes)
		throw std::runtime_error("expected exactly one square BF16 projection matrix");
	std::vector<Weight> data(count);
	if (!input.seekg(0).read(reinterpret_cast<char*>(data.data()), bytes))
		throw std::runtime_error("short weight read");
	return data;
}

std::vector<Weight> activations(int hidden) {
	std::vector<Weight> data(max_tokens * hidden);
	std::uint32_t state = 191;
	for (auto& v : data) {
		state = 1664525u * state + 1013904223u;
		v = __float2bfloat16_rn((static_cast<int>(state >> 24) - 128) / 128.0f);
	}
	return data;
}

struct Sample {
	int index;
	double expected;
};

std::vector<Sample> reference(const std::vector<Weight>& w, const std::vector<Weight>& x, int hidden, int tokens) {
	std::vector<Sample> samples;
	for (int t = 0; t < tokens; t += std::max(1, tokens / 4 - 1)) {
		for (int r = 0; r < 16; ++r) {
			const int row = r * (hidden - 1) / 15;
			double sum = 0;
			for (int k = 0; k < hidden; ++k)
				sum += double(__bfloat162float(w[row * hidden + k])) * __bfloat162float(x[t * hidden + k]);
			samples.push_back({t * hidden + row, sum});
		}
	}
	if (std::none_of(samples.begin(), samples.end(), [](const Sample& s) { return std::abs(s.expected) > 0.001; }))
		throw std::runtime_error("no measurable signal in CPU projection reference");
	return samples;
}

// Delay only this stream. Clock changes can affect the duration, measured with events below.
__global__ void delay_collective() {
	const auto start = clock64();
	for (int i = 0; i < 50000 && clock64() - start < 20000000; ++i)
		__nanosleep(1000);
}

struct Rank {
	int id = -1;
	char bus[32]{};
	cudaStream_t stream{};
	std::array<cudaEvent_t, 4> markers{};
	cublasHandle_t blas{};
	Weight* matrix{};
	Weight* input{};
	float* output{};

	Rank() = default;
	Rank(const Rank&) = delete;
	Rank& operator=(const Rank&) = delete;
	~Rank() {
		if (id < 0)
			return;
		release(cudaSetDevice(id), "cudaSetDevice");
		if (blas)
			release(cublasDestroy(blas), "cublasDestroy");
		for (auto event : markers)
			if (event)
				release(cudaEventDestroy(event), "cudaEventDestroy");
		if (stream)
			release(cudaStreamDestroy(stream), "cudaStreamDestroy");
		if (output)
			release(cudaFree(output), "cudaFree output");
		if (input)
			release(cudaFree(input), "cudaFree input");
		if (matrix)
			release(cudaFree(matrix), "cudaFree matrix");
	}

	void initialize(int index, int hidden, int cols, const Weight* w, const Weight* x) {
		check(cudaSetDevice(index), "device setup");
		id = index;
		check(cudaDeviceGetPCIBusId(bus, sizeof(bus), id), "PCI bus");
		check(cudaStreamCreateWithFlags(&stream, cudaStreamNonBlocking), "stream");
		for (auto& event : markers)
			check(cudaEventCreate(&event), "event");
		check(cublasCreate(&blas), "cuBLAS handle");
		check(cublasSetStream(blas, stream), "cuBLAS stream");
		const auto pitch = cols * sizeof(Weight);
		const auto stride = hidden * sizeof(Weight);
		check(cudaMalloc(&matrix, pitch * hidden), "matrix");
		check(cudaMalloc(&input, pitch * max_tokens), "input");
		check(cudaMalloc(&output, hidden * max_tokens * sizeof(float)), "output");
		check(cudaMemcpy2D(matrix, pitch, w + cols * id, stride, pitch, hidden, cudaMemcpyHostToDevice),
		      "weight shard");
		check(cudaMemcpy2D(input, pitch, x + cols * id, stride, pitch, max_tokens, cudaMemcpyHostToDevice),
		      "activation shard");
		check(cudaDeviceSynchronize(), "shard upload");
	}

	void project(int hidden, int cols, int tokens, bool delayed) const {
		check(cudaSetDevice(id), "select rank");
		check(cudaEventRecord(markers[0], stream), "start");
		const float one = 1, zero = 0;
		// Row-major weight slices are column-major [cols, hidden] in cuBLAS.
		check(cublasGemmEx(blas, CUBLAS_OP_T, CUBLAS_OP_N, hidden, tokens, cols, &one, matrix, CUDA_R_16BF,
				   cols, input, CUDA_R_16BF, cols, &zero, output, CUDA_R_32F, hidden, CUBLAS_COMPUTE_32F,
				   CUBLAS_GEMM_DEFAULT),
		      "BF16 projection");
		check(cudaEventRecord(markers[1], stream), "GEMM end");
		if (delayed) {
			delay_collective<<<1, 1, 0, stream>>>();
			check(cudaGetLastError(), "delay launch");
		}
		check(cudaEventRecord(markers[2], stream), "pre-collective");
	}

	float elapsed(int first, int last) const {
		float ms = 0;
		check(cudaEventElapsedTime(&ms, markers[first], markers[last]), "elapsed");
		return ms;
	}

	double validate(const std::vector<Sample>& samples, std::vector<float>& host) const {
		check(cudaSetDevice(id), "select output");
		check(cudaMemcpy(host.data(), output, host.size() * sizeof(float), cudaMemcpyDeviceToHost), "output");
		if (!std::all_of(host.begin(), host.end(), [](float v) { return std::isfinite(v); }))
			throw std::runtime_error("nonfinite projection output");
		double worst = 0;
		for (const auto& sample : samples) {
			const auto error = std::abs(host[sample.index] - sample.expected);
			if (!std::isfinite(error) || error > 0.0005 * (1 + std::abs(sample.expected)))
				throw std::runtime_error("projection differs from unsharded CPU reference");
			worst = std::max(worst, error);
		}
		return worst;
	}
};

using Ranks = std::array<Rank, max_ranks>;

class Collective {
public:
	explicit Collective(int tp) : width(tp) {}
	void initialize() {
		if (width > 1)
			check(ncclCommInitAll(comms.data(), width, nullptr), "NCCL initialization");
	}
	Collective(const Collective&) = delete;
	Collective& operator=(const Collective&) = delete;
	~Collective() {
		for (auto comm : comms)
			if (comm)
				release(ncclCommAbort(comm), "ncclCommAbort");
	}

	void close() {
		for (auto& comm : comms) {
			if (comm) {
				const auto result = ncclCommDestroy(comm);
				comm = nullptr;
				check(result, "NCCL shutdown");
			}
		}
	}

	void reduce(const Ranks& ranks, int count) const {
		if (width == 1)
			return;
		check(ncclGroupStart(), "NCCL group");
		ncclResult_t status = ncclSuccess;
		for (int i = 0; i < width; ++i) {
			const auto& r = ranks[i];
			status = ncclAllReduce(r.output, r.output, count, ncclFloat, ncclSum, comms[i], r.stream);
			if (status != ncclSuccess)
				break;
		}
		const auto end = ncclGroupEnd();
		check(status, "AllReduce");
		check(end, "NCCL launch");
	}

private:
	int width;
	std::array<ncclComm_t, max_ranks> comms{};
};

struct Schedule {
	std::uint64_t cpu_ns, runqueue_ns, slices;
};

Schedule scheduling() {
	Schedule s{};
	if (!(std::ifstream("/proc/thread-self/schedstat") >> s.cpu_ns >> s.runqueue_ns >> s.slices))
		throw std::runtime_error("cannot read launcher schedstat");
	return s;
}

void measure(const Ranks& ranks, const Collective& group, int hidden, int tp, int tokens,
	     const std::vector<Sample>& samples, std::string_view phase, int steps, int delayed = -1) {
	std::vector<float> host(hidden * tokens);
	for (int step = 0; step < steps; ++step) {
		const auto before = scheduling();
		const auto start = Clock::now();
		for (int i = 0; i < tp; ++i)
			ranks[i].project(hidden, hidden / tp, tokens, i == delayed);
		group.reduce(ranks, hidden * tokens);
		for (int i = 0; i < tp; ++i) {
			check(cudaSetDevice(i), "select completion device");
			check(cudaEventRecord(ranks[i].markers[3], ranks[i].stream), "completion");
		}
		for (int i = 0; i < tp; ++i)
			check(cudaEventSynchronize(ranks[i].markers[3]), "wait for completion");
		const auto finish = Clock::now();
		const auto after = scheduling();
		const auto wall = std::chrono::duration<double, std::milli>(finish - start).count();
		const auto begin_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(start.time_since_epoch());
		const auto end_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(finish.time_since_epoch());
		double worst = 0;
		for (int i = 0; i < tp; ++i)
			worst = std::max(worst, ranks[i].validate(samples, host));

		std::cout << R"({"phase":")" << phase << R"(","step":)" << step << R"(,"hidden":)" << hidden
			  << R"(,"pid":)" << getpid() << R"(,"start_mono_ns":)" << begin_ns.count()
			  << R"(,"end_mono_ns":)" << end_ns.count()
			  << R"(,"tokens":)" << tokens << R"(,"tp":)" << tp << R"(,"wall_ms":)" << wall
			  << R"(,"cpu_ns":)" << after.cpu_ns - before.cpu_ns
			  << R"(,"runqueue_ns":)" << after.runqueue_ns - before.runqueue_ns
			  << R"(,"slices":)" << after.slices - before.slices << R"(,"injected_rank":)" << delayed
			  << R"(,"max_abs_error":)" << worst << R"(,"samples_per_rank":)" << samples.size()
			  << R"(,"ranks":[)";
		for (int i = 0; i < tp; ++i) {
			const auto& r = ranks[i];
			std::cout << (i ? "," : "") << R"({"rank":)" << i << R"(,"bus":")" << r.bus
				  << R"(","gemm_ms":)" << r.elapsed(0, 1) << R"(,"delay_ms":)" << r.elapsed(1, 2)
				  << R"(,"allreduce_ms":)" << (tp > 1 ? r.elapsed(2, 3) : 0)
				  << R"(,"gpu_ms":)" << r.elapsed(0, 3) << "}";
		}
		std::cout << "]}" << std::endl;
	}
}
}  // namespace

int main(int argc, char** argv) {
	try {
		if (argc < 4 || argc > 5)
			throw std::invalid_argument("usage: projection FILE HIDDEN TP [SLOW_RANK]");
		const int hidden = number(argv[2]), tp = number(argv[3]), delayed = argc == 5 ? number(argv[4]) : -1;
		if (hidden != 5120 || (tp != 1 && tp != 2 && tp != 4 && tp != 8) || delayed >= tp)
			throw std::invalid_argument("invalid projection geometry or slow rank");
		std::cout.exceptions(std::ios::badbit | std::ios::failbit);
		int devices = 0;
		check(cudaGetDeviceCount(&devices), "device inventory");
		if (devices < tp)
			throw std::runtime_error("insufficient visible devices");
		const auto w = load(argv[1], hidden);
		const auto x = activations(hidden);
		Ranks ranks;
		for (int i = 0; i < tp; ++i)
			ranks[i].initialize(i, hidden, hidden / tp, w.data(), x.data());
		Collective group(tp);
		group.initialize();
		for (int tokens : {1, max_tokens}) {
			const auto samples = reference(w, x, hidden, tokens);
			measure(ranks, group, hidden, tp, tokens, samples, "warmup", 5);
			measure(ranks, group, hidden, tp, tokens, samples, "baseline", 20);
			if (delayed >= 0) {
				measure(ranks, group, hidden, tp, tokens, samples, "injected", 5, delayed);
				measure(ranks, group, hidden, tp, tokens, samples, "recovery", 20);
			}
		}
		group.close();
		return 0;
	} catch (const std::exception& error) {
		std::cerr << "projection: " << error.what() << '\n';
		return 1;
	}
}
