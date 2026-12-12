/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * LD_PRELOAD shim that records fsync/fdatasync latency and the file each call
 * touched. The benchmark uses it to separate staged-file durability syncs from
 * job-checkpoint database writes without instrumenting the daemon.
 *
 * Output: one tab-separated line per call, appended to $SD_IO_TRACE:
 *   <monotonic_ns>\t<op>\t<fd_path>\t<duration_ns>\t<result>
 *
 * Build:
 *   cc -O2 -fPIC -shared -o libsd-fsync-trace.so io_fsync_trace.c -ldl -pthread
 */

#define _GNU_SOURCE

#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <time.h>
#include <unistd.h>

typedef int (*sync_fn)(int);

static sync_fn real_fsync = NULL;
static sync_fn real_fdatasync = NULL;
static int trace_fd = -1;
static pthread_once_t init_once = PTHREAD_ONCE_INIT;

static long long monotonic_ns(void) {
	struct timespec ts;
	clock_gettime(CLOCK_MONOTONIC, &ts);
	return (long long)ts.tv_sec * 1000000000LL + ts.tv_nsec;
}

static void trace_init(void) {
	real_fsync = (sync_fn)dlsym(RTLD_NEXT, "fsync");
	real_fdatasync = (sync_fn)dlsym(RTLD_NEXT, "fdatasync");
	const char *path = getenv("SD_IO_TRACE");
	if (path == NULL || *path == '\0') {
		trace_fd = -2;
		return;
	}
	trace_fd = open(path, O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0644);
	if (trace_fd < 0) {
		trace_fd = -2;
	}
}

static void record(const char *op, int fd, long long start_ns, long long end_ns, int result) {
	if (trace_fd < 0) {
		return;
	}

	char link[64];
	char path[PATH_MAX];
	snprintf(link, sizeof(link), "/proc/self/fd/%d", fd);
	ssize_t n = readlink(link, path, sizeof(path) - 1);
	if (n < 0) {
		n = 0;
	}
	path[n] = '\0';

	/* One write per line keeps concurrent threads from interleaving. */
	char line[PATH_MAX + 160];
	int len = snprintf(
		line,
		sizeof(line),
		"%lld\t%s\t%s\t%lld\t%d\n",
		start_ns,
		op,
		path,
		end_ns - start_ns,
		result
	);
	if (len > 0) {
		ssize_t ignored = write(trace_fd, line, (size_t)len);
		(void)ignored;
	}
}

int fsync(int fd) {
	pthread_once(&init_once, trace_init);
	if (real_fsync == NULL) {
		errno = ENOSYS;
		return -1;
	}
	long long start = monotonic_ns();
	int result = real_fsync(fd);
	int saved_errno = errno;
	long long end = monotonic_ns();
	record("fsync", fd, start, end, result);
	errno = saved_errno;
	return result;
}

int fdatasync(int fd) {
	pthread_once(&init_once, trace_init);
	if (real_fdatasync == NULL) {
		errno = ENOSYS;
		return -1;
	}
	long long start = monotonic_ns();
	int result = real_fdatasync(fd);
	int saved_errno = errno;
	long long end = monotonic_ns();
	record("fdatasync", fd, start, end, result);
	errno = saved_errno;
	return result;
}
