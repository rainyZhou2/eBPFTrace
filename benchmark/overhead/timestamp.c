#include <stdio.h>
#include <time.h>

int __real_fflush(FILE *);

int __wrap_fflush(FILE *stream)
{
	struct timespec ts;
	if (stream == stdout && (clock_gettime(CLOCK_MONOTONIC, &ts) ||
				 fprintf(stream, "@%lld%09ld\n", (long long)ts.tv_sec, ts.tv_nsec) < 0))
		return EOF;
	return __real_fflush(stream);
}
