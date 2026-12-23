#ifndef LG_USAGE_H
#define LG_USAGE_H

#include <stdint.h>
#include <sys/types.h>

/*
 * Host and process figures for LG_OP_USAGE. Every piece is optional: a field group is only valid when its have_* flag is
 * set (no process backend, no statvfs). Nothing here touches job data.
 */
/* systems with a process and memory backend in usage.c; elsewhere those groups are always absent */
#if defined(__linux__) || defined(__APPLE__) || defined(__FreeBSD__) || defined(__OpenBSD__) || defined(__NetBSD__)
#define LG_USAGE_HAVE_PROCS 1
#else
#define LG_USAGE_HAVE_PROCS 0
#endif

typedef struct {
	int have_load;
	double load[3];                  /* 1, 5, 15 minute load averages */
	int have_mem;
	uint64_t mem_total, mem_available; /* bytes (MemAvailable on Linux) */
	int have_proc;
	unsigned procs;                  /* processes in the tree rooted at the pid */
	uint64_t rss_bytes;              /* resident set of the tree */
	uint64_t cpu_us;                 /* user + system CPU of the tree, plus the root's reaped children */
	int have_fs;
	uint64_t fs_free, fs_total;      /* bytes available to unprivileged users / total, of dir's filesystem */
} lg_usage_host_t;

/* root 0 = this process */
void lg_usage_host(const char *dir, pid_t root, lg_usage_host_t *out);

#endif
