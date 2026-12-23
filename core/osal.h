#ifndef LG_OSAL_H
#define LG_OSAL_H

#include<stdint.h>
#include<sys/types.h>
#include<unistd.h>

/* the OS abstraction layer: one name for each thing that differs between operating systems. The functions are in osal.c. */

/* systems where a unix socket can name its peer's effective uid and gid (osal_peer_ids) */
#if defined(__linux__) || defined(__APPLE__) || defined(__FreeBSD__) || defined(__OpenBSD__) || defined(__NetBSD__) || defined(__DragonFly__)
#define OSAL_HAVE_PEER_IDS 1
#endif

#ifdef OSAL_HAVE_PEER_IDS
/* the effective uid and gid of the process at the other end of a connected unix socket, as of its connect(): SO_PEERCRED on
 * Linux, getpeereid() on macOS and the BSDs. 0, or -1 with errno set. */
int osal_peer_ids(int fd, uid_t *uid, gid_t *gid);
#endif

/* for a process that holds a secret: no core file and, where the system allows, no ptrace by other processes of the same user
 * (Linux PR_SET_DUMPABLE, FreeBSD PROC_TRACE_CTL); elsewhere the core file limit is set to 0. 0, or -1 with errno set. */
int osal_no_dump(void);

/* microseconds on a monotonic clock, from an arbitrary start: for measuring durations, which a step of the wall clock must
 * not move. The coarse variant where the system has one (a few milliseconds of resolution, read without a system call):
 * CLOCK_MONOTONIC_COARSE on Linux, CLOCK_MONOTONIC_FAST on FreeBSD, CLOCK_MONOTONIC_RAW_APPROX on macOS; CLOCK_MONOTONIC
 * elsewhere, or when the coarse one is refused at run time. */
int64_t osal_mono_us(void);

#ifndef HAVE_FDATASYNC
#if _POSIX_SYNCHRONIZED_IO > 0
#define HAVE_FDATASYNC 1
#endif
#endif

#if HAVE_FDATASYNC
#define OSAL_FDATASYNC(fd) fdatasync((fd))
#else

// macOS
#ifdef F_FULLFSYNC
//#warning fdatasync(fd) => fcntl(fd, F_FULLSYNC)
#define OSAL_FDATASYNC(fd) fcntl((fd), F_FULLFSYNC)
#else
// fallback to fsync
//#warning fdatasync(fd) => fsync(fd)
#define OSAL_FDATASYNC(fd) fsync((fd))
#endif

#endif

#endif
