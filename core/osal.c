#define _GNU_SOURCE
#include<sys/types.h>
#include<sys/socket.h>
#include<sys/resource.h>
#include<time.h>
#include<unistd.h>
#if defined(__linux__)
#include<sys/prctl.h>
#elif defined(__FreeBSD__)
#include<sys/procctl.h>
#endif

#include"osal.h"

#ifdef OSAL_HAVE_PEER_IDS
int osal_peer_ids(int fd, uid_t *uid, gid_t *gid){
#if defined(__linux__)
	struct ucred uc;
	socklen_t ul = sizeof uc;
	if(getsockopt(fd, SOL_SOCKET, SO_PEERCRED, &uc, &ul) < 0)
		return -1;
	*uid = uc.uid;
	*gid = uc.gid;
	return 0;
#else
	return getpeereid(fd, uid, gid);
#endif
}
#endif

int osal_no_dump(void){
#if defined(__linux__)
	return prctl(PR_SET_DUMPABLE, 0);
#elif defined(__FreeBSD__)
	int ctl = PROC_TRACE_CTL_DISABLE;
	return procctl(P_PID, getpid(), PROC_TRACE_CTL, &ctl);
#else
	struct rlimit rl = { 0, 0 };
	return setrlimit(RLIMIT_CORE, &rl);
#endif
}

int64_t osal_mono_us(void){
	struct timespec ts;
#if defined(CLOCK_MONOTONIC_COARSE)
	const clockid_t coarse = CLOCK_MONOTONIC_COARSE;
#elif defined(CLOCK_MONOTONIC_FAST)
	const clockid_t coarse = CLOCK_MONOTONIC_FAST;
#elif defined(CLOCK_MONOTONIC_RAW_APPROX)
	const clockid_t coarse = CLOCK_MONOTONIC_RAW_APPROX;
#else
	const clockid_t coarse = CLOCK_MONOTONIC;
#endif
	if(clock_gettime(coarse, &ts) && clock_gettime(CLOCK_MONOTONIC, &ts))
		return 0; // POSIX requires CLOCK_MONOTONIC on every system lg targets
	return (int64_t)ts.tv_sec * 1000000 + ts.tv_nsec / 1000;
}
