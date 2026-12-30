// SPDX-License-Identifier: Apache-2.0
// Waits on "the GPU" the way a training step does. Prints its tid and the
// host stub address of matmul_kernel, waits for a byte on stdin, then:
//  1. launches flash_attn_fwd through the driver on stream 0x5000 and syncs
//     that stream (sleeps 40ms inside the call);
//  2. launches matmul_kernel three times through the runtime on stream
//     0x6000, records event 0x77 on it and syncs the event (sleeps 40ms);
//  3. issues an NCCL collective and syncs the default stream through the
//     runtime (sleeps 40ms inside the nested driver call);
//  4. syncs the context, spinning 40ms on the CPU.
// Then waits for another byte so the caller can symbolize, and exits.
//
// With the argument "hang" it instead launches stuck_kernel on stream
// 0x5000, syncs the context (spinning) and then the stream (sleeping), each
// as long as FAKE_CUDA_MS says, printing "spin" and "sleep" as it enters
// them.
#define _GNU_SOURCE
#include <stddef.h>
#include <stdio.h>
#include <string.h>
#include <sys/syscall.h>
#include <unistd.h>

typedef struct {
	unsigned x, y, z;
} dim3;

int ncclAllReduce(const void *send, void *recv, unsigned long count, int type, int op, void *comm, void *s);
int ncclBroadcast(const void *send, void *recv, unsigned long count, int type, int root, void *comm, void *s);
int ncclSend(const void *send, unsigned long count, int type, int peer, void *comm, void *s);
int cudaStreamCreate(void **out);
int cudaStreamCreateWithFlags(void **out, unsigned flags);
int cudaStreamDestroy(void *s);
int cudaStreamSynchronize_ptsz(void *s);
int cudaHostAlloc(void **out, size_t n, unsigned flags);
int __cudaGetKernel(void **out, const void *stub);
int __cudaLaunchKernel(const void *handle, dim3 grid, dim3 block, void **args, size_t shmem, void *s);
int cuModuleGetFunction(void **out, void *m, const char *name);
int cuLaunchKernel(void *f, unsigned gx, unsigned gy, unsigned gz, unsigned bx, unsigned by, unsigned bz,
		   unsigned shmem, void *s, void **params, void **extra);
int cuStreamSynchronize(void *s);
int cudaLaunchKernel(const void *func, dim3 grid, dim3 block, void **args, size_t shmem, void *s);
int cudaEventRecord(void *e, void *s);
int cudaStreamWaitEvent(void *s, void *e, unsigned flags);
int cudaEventSynchronize(void *e);
int cudaStreamSynchronize(void *s);
int cuCtxSynchronize(void);
int cudaGraphLaunch(void *e, void *s);
int cuGraphLaunch(void *e, void *s);
int cudaSetDevice(int device);
int cudaDeviceReset(void);
int cudaEventDestroy(void *e);
int cudaEventCreateWithFlags(void **out, unsigned flags);
int cuCtxCreate_v2(void **out, unsigned flags, int device);
int cuCtxDestroy_v2(void *context);
int cuCtxSetCurrent(void *context);
int cuCtxGetCurrent(void **out);
int cuCtxPushCurrent_v2(void *context);
int cuCtxPopCurrent_v2(void **out);
void fail_next_sync(void);
void set_submit_hook(void (*hook)(void *));

static void nested_event(void *s)
{
	void *context;
	cuCtxGetCurrent(&context);
	cuCtxSetCurrent(context);
	cudaEventRecord((void *)0xf1, s);
}

static void contexts(void)
{
	void *s = (void *)0x5000, *e = (void *)0x77, *context, *out;
	ncclSend(NULL, 1, 0, 1, (void *)0xabc, s);
	cudaStreamSynchronize(s);
	cudaSetDevice(0);
	ncclAllReduce(NULL, NULL, 1, 0, 0, (void *)0xabc, s);
	cudaEventRecord(e, s);
	cudaSetDevice(1);
	ncclBroadcast(NULL, NULL, 1, 0, 0, (void *)0xdef, s);
	cudaEventRecord(e, s);
	cuCtxSynchronize();
	cudaSetDevice(0);
	fail_next_sync();
	cudaStreamSynchronize(s);
	cudaEventSynchronize(e);
	cudaStreamSynchronize(s);

	cuCtxCreate_v2(&context, 0, 0);
	ncclSend(NULL, 1, 0, 1, (void *)0xabc, s);
	cudaEventRecord(e, s);
	cudaStreamWaitEvent((void *)0x7100, e, 0);
	cudaStreamWaitEvent((void *)0x7200, e, 0);
	cudaEventRecord(e, (void *)0x7300);
	cudaStreamSynchronize((void *)0x7100);
	cudaStreamSynchronize((void *)0x7200);
	cudaEventSynchronize(e);
	cudaEventDestroy(e);
	cudaEventSynchronize(e);
	cuCtxPopCurrent_v2(&out);
	cudaStreamSynchronize(s);
	cuCtxPushCurrent_v2(context);
	cudaStreamSynchronize(s);
	ncclSend(NULL, 1, 0, 1, (void *)0xabc, s);
	cuCtxDestroy_v2(context);
	cuCtxCreate_v2(&context, 0, 0);
	cuCtxSetCurrent(context);
	cudaStreamSynchronize(s);
	cudaSetDevice(1);
	ncclSend(NULL, 1, 0, 1, (void *)0xabc, s);
	cudaDeviceReset();
	cudaSetDevice(1);
	cudaStreamSynchronize(s);
}

/* Stands for the host stub nvcc generates for a __global__ function. */
__attribute__((noinline)) void matmul_kernel(void)
{
	__asm__ volatile("");
}

/* Match nvcc's host stub symbol when the first __cudaGetKernel preceded attachment. */
__attribute__((noinline)) void cached_launch(void *s) __asm__("_Z29__device_stub__Z10short_tailyy");
void cached_launch(void *s)
{
	dim3 one = { 1, 1, 1 };
	__cudaLaunchKernel((void *)0xabcd1000, one, one, NULL, 0, s);
	__asm__ volatile("" ::: "memory");
}

static void isolation(void)
{
	void *a, *b, *handle;
	dim3 one = { 1, 1, 1 };
	cudaStreamCreateWithFlags(&a, 0);
	cudaStreamCreateWithFlags(&b, 1);
	ncclAllReduce(NULL, NULL, 1, 0, 0, (void *)0xabc, a);
	ncclBroadcast(NULL, NULL, 1, 0, 0, (void *)0xdef, b);
	cudaStreamSynchronize(a);
	cudaStreamSynchronize(b);
	ncclSend(NULL, 1, 0, 1, (void *)0xabc, a);
	cudaHostAlloc(NULL, 0, 0);
	cudaEventRecord((void *)0x77, a);
	cudaEventSynchronize((void *)0x77);
	cudaStreamSynchronize(a);
	cudaLaunchKernel((const void *)matmul_kernel, one, one, NULL, 0, a);
	cudaGraphLaunch((void *)0x1234, b);
	cudaStreamSynchronize((void *)1);
	cudaLaunchKernel((const void *)matmul_kernel, one, one, NULL, 0, (void *)2);
	cudaGraphLaunch((void *)0x1234, b);
	cudaStreamSynchronize_ptsz(NULL);
	cudaStreamDestroy(a);
	cudaStreamCreateWithFlags(&a, 0);
	__cudaGetKernel(&handle, (const void *)matmul_kernel);
	__cudaLaunchKernel(handle, one, one, NULL, 0, a);
	cudaStreamSynchronize(a);
	cached_launch(a);
	cudaStreamSynchronize(a);
	ncclSend(NULL, 1, 0, 1, (void *)0xabc, b);
	cudaStreamDestroy(b);
	cudaStreamCreateWithFlags(&b, 1);
	cudaStreamSynchronize(b);

	/* An event cannot wait for a collective submitted after its record. */
	cudaEventRecord((void *)0x88, b);
	ncclSend(NULL, 1, 0, 1, (void *)0xabc, b);
	cudaEventSynchronize((void *)0x88);
	cudaStreamSynchronize(b);

	/* Synchronization provides no evidence to select one communicator. */
	ncclAllReduce(NULL, NULL, 1, 0, 0, (void *)0xabc, b);
	ncclBroadcast(NULL, NULL, 1, 0, 0, (void *)0xdef, b);
	cudaStreamSynchronize(b);
	cudaEventSynchronize((void *)0x99);
}

static void crossstream(void)
{
	void *a, *b;
	cudaStreamCreateWithFlags(&a, 0);
	cudaStreamCreateWithFlags(&b, 1);

	/* Event waits copy a collective mark onto two other streams. The context
	 * sync completes it, so the copy left on 0x7200 must not later replace
	 * the broadcast queued on b. */
	ncclAllReduce(NULL, NULL, 1, 0, 0, (void *)0xabc, a);
	cudaEventRecord((void *)0x41, a);
	cudaStreamWaitEvent((void *)0x7200, (void *)0x41, 0);
	cudaStreamWaitEvent((void *)0x7300, (void *)0x41, 0);
	cuCtxSynchronize();
	ncclBroadcast(NULL, NULL, 1, 0, 0, (void *)0xdef, b);
	cudaEventRecord((void *)0x42, (void *)0x7200);
	cudaStreamWaitEvent(b, (void *)0x42, 0);
	cudaStreamSynchronize(b);

	/* Two outstanding collectives reach b, one through an event wait. */
	ncclAllReduce(NULL, NULL, 1, 0, 0, (void *)0xabc, a);
	cudaEventRecord((void *)0x43, a);
	ncclSend(NULL, 1, 0, 1, (void *)0xabc, b);
	cudaStreamWaitEvent(b, (void *)0x43, 0);
	cudaStreamSynchronize(b);
}

int main(int argc, char **argv)
{
	void *f = NULL;
	dim3 one = { 1, 1, 1 };
	char c;

	printf("%ld %p\n", (long)syscall(SYS_gettid), (void *)matmul_kernel);
	fflush(stdout);
	if (read(0, &c, 1) != 1)
		return 1;

	if (argc > 1 && strcmp(argv[1], "initial-event") == 0) {
		void *s = (void *)0x5500, *context, *e;
		cuCtxGetCurrent(&context);
		if (cudaEventCreateWithFlags(&e, 2))
			return 1;
		cudaStreamWaitEvent(s, e, 0);
		cudaEventSynchronize(e);
		ncclSend(NULL, 1, 0, 1, (void *)0xabc, s);
		cudaEventRecord(e, s);
		cudaEventSynchronize(e);
		cudaEventDestroy(e);
		if (cudaEventCreateWithFlags(&e, 2))
			return 1;
		cudaEventSynchronize(e);
		goto done;
	}
	if (argc > 1 && strcmp(argv[1], "unknown-event") == 0) {
		void *context, *e;
		cuCtxGetCurrent(&context);
		if (!cudaEventCreateWithFlags(&e, 0xff))
			return 1;
		cudaEventSynchronize(e);
		if (cudaEventCreateWithFlags(&e, 6))
			return 1;
		cudaEventSynchronize(e);
		goto done;
	}
	if (argc > 1 && strcmp(argv[1], "late-attach") == 0) {
		void *s = (void *)0x5500, *context;
		cuCtxGetCurrent(&context);
		set_submit_hook(nested_event);
		ncclSend(NULL, 1, 0, 1, (void *)0xabc, s);
		set_submit_hook(NULL);
		cudaStreamWaitEvent((void *)0x6600, (void *)0xf1, 0);
		cuCtxGetCurrent(&context);
		cudaStreamSynchronize(s);
		ncclSend(NULL, 1, 0, 1, (void *)0xabc, s);
		cuCtxDestroy_v2(context);
		cuCtxGetCurrent(&context);
		cudaStreamSynchronize(s);
		goto done;
	}
	if (argc > 1 && strcmp(argv[1], "contexts") == 0) {
		contexts();
		goto done;
	}
	cudaSetDevice(0);
	if (argc > 1 && strcmp(argv[1], "isolation") == 0) {
		isolation();
		goto done;
	}
	if (argc > 1 && strcmp(argv[1], "crossstream") == 0) {
		crossstream();
		goto done;
	}

	if (argc > 1 && strcmp(argv[1], "graph") == 0) {
		/* Runtime and driver graph launches, each followed by its own
		 * stream sync. The agent must count one queued graph per stream,
		 * not the runtime's nested driver call as well. */
		cudaGraphLaunch((void *)0x1234, (void *)0x7000);
		cudaStreamSynchronize((void *)0x7000);
		cuGraphLaunch((void *)0x5678, (void *)0x7100);
		cuStreamSynchronize((void *)0x7100);
		printf("done\n");
		fflush(stdout);
		if (read(0, &c, 1) != 1)
			return 1;
		return 0;
	}

	if (argc > 1 && strcmp(argv[1], "hang") == 0) {
		cuModuleGetFunction(&f, (void *)0x1000, "stuck_kernel");
		cuLaunchKernel(f, 1, 1, 1, 1, 1, 1, 0, (void *)0x5000, NULL, NULL);
		printf("spin\n");
		fflush(stdout);
		cuCtxSynchronize();
		printf("sleep\n");
		fflush(stdout);
		cuStreamSynchronize((void *)0x5000);
		return 0;
	}

	void *a, *b;
	cudaStreamCreateWithFlags(&a, 0);
	cudaStreamCreate(&b);
	cuModuleGetFunction(&f, (void *)0x1000, "flash_attn_fwd");
	cuLaunchKernel(f, 1, 1, 1, 1, 1, 1, 0, a, NULL, NULL);
	cuStreamSynchronize(a);

	for (int i = 0; i < 3; i++)
		cudaLaunchKernel((const void *)matmul_kernel, one, one, NULL, 0, b);
	cudaEventRecord((void *)0x77, b);
	cudaEventSynchronize((void *)0x77);

	ncclAllReduce(NULL, NULL, 0, 0, 0, NULL, NULL);
	cudaStreamSynchronize(NULL);
	cuCtxSynchronize();

done:
	printf("done\n");
	fflush(stdout);
	if (read(0, &c, 1) != 1)
		return 1;
	return 0;
}
