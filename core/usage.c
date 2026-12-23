#include <ctype.h>
#include <dirent.h>
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/resource.h>
#include <sys/statvfs.h>
#include <unistd.h>

#if defined(__APPLE__)
#include <libproc.h>
#include <mach/mach.h>
#include <mach/mach_time.h>
#include <sys/sysctl.h>
#elif defined(__FreeBSD__)
#include <sys/param.h>
#include <sys/sysctl.h>
#include <sys/user.h>
#elif defined(__OpenBSD__)
#include <sys/param.h>
#include <sys/sysctl.h>
#include <uvm/uvmexp.h>
#elif defined(__NetBSD__)
#include <sys/param.h>
#include <sys/sysctl.h>
#include <uvm/uvm_extern.h>
#endif

#include "usage.h"

/*
 * Per-process figures are read by one backend per OS (/proc on Linux, libproc on macOS, the kern.proc sysctl on
 * FreeBSD, OpenBSD and NetBSD) into a flat list; the process tree and the totals are worked out once, below. A system
 * without a backend leaves the process and memory groups absent.
 */
typedef struct { pid_t pid, ppid; uint64_t cpu_us, child_us, rss_bytes; } proc_t;

#define US_PER_SEC UINT64_C(1000000)

#if defined(__linux__)

static int read_stat(pid_t pid, proc_t *p, long hz, long pg){
	char path[64], buf[1024];
	snprintf(path, sizeof path, "/proc/%d/stat", (int)pid);
	FILE *f = fopen(path, "r");
	if(!f)
		return 0;
	size_t n = fread(buf, 1, sizeof buf - 1, f);
	fclose(f);
	buf[n] = 0;
	char *e = strrchr(buf, ')'); // the command name may hold anything, including ')'
	if(!e)
		return 0;
	// after the name: state ppid, five fields to skip, four fault counts, utime stime cutime cstime, four to skip, starttime vsize, rss
	char st;
	int ppid;
	unsigned long long ut, stt, cut, cst;
	long long rss;
	int got = sscanf(e + 2, "%c %d %*d %*d %*d %*d %*u %*u %*u %*u %*u %llu %llu %llu %llu %*d %*d %*d %*d %*u %*u %lld",
	                 &st, &ppid, &ut, &stt, &cut, &cst, &rss);
	if(got < 7)
		return 0;
	p->pid = pid;
	p->ppid = ppid;
	p->cpu_us = (ut + stt) * (US_PER_SEC / (uint64_t)hz);
	p->child_us = (cut + cst) * (US_PER_SEC / (uint64_t)hz);
	p->rss_bytes = rss > 0 ? (uint64_t)rss * (uint64_t)pg : 0;
	return 1;
}

static proc_t *list_procs(size_t *count){
	DIR *d = opendir("/proc");
	if(!d)
		return NULL;
	long hz = sysconf(_SC_CLK_TCK), pg = sysconf(_SC_PAGESIZE);
	if(hz <= 0 || hz > 1000000) hz = 100;
	if(pg <= 0) pg = 4096;
	proc_t *v = NULL;
	size_t n = 0, cap = 0;
	struct dirent *de;
	while((de = readdir(d))){
		if(!isdigit((unsigned char)de->d_name[0]))
			continue;
		proc_t p;
		if(!read_stat((pid_t)atoi(de->d_name), &p, hz, pg))
			continue;
		if(n == cap){
			cap = cap ? cap * 2 : 128;
			proc_t *x = realloc(v, cap * sizeof *v);
			if(!x){
				free(v);
				closedir(d);
				return NULL;
			}
			v = x;
		}
		v[n++] = p;
	}
	closedir(d);
	*count = n;
	return v;
}

static void meminfo(lg_usage_host_t *out){
	FILE *f = fopen("/proc/meminfo", "r");
	if(!f)
		return;
	char line[256];
	int have = 0;
	while(fgets(line, sizeof line, f)){
		unsigned long long kb;
		if(sscanf(line, "MemTotal: %llu kB", &kb) == 1){
			out->mem_total = kb * 1024;
			have |= 1;
		}else if(sscanf(line, "MemAvailable: %llu kB", &kb) == 1){
			out->mem_available = kb * 1024;
			have |= 2;
		}
	}
	fclose(f);
	out->have_mem = have == 3;
}

#elif defined(__APPLE__)

static uint64_t abs_to_us(uint64_t t, const mach_timebase_info_data_t *tb){
	// mach absolute time units: nanoseconds on Intel, 125/3 ns on Apple silicon; split to keep the product in range
	uint64_t ns = (t / tb->denom) * tb->numer + (t % tb->denom) * tb->numer / tb->denom;
	return ns / 1000;
}

static proc_t *list_procs(size_t *count){
	mach_timebase_info_data_t tb;
	if(mach_timebase_info(&tb) != KERN_SUCCESS || !tb.denom)
		return NULL;
	int bytes = proc_listpids(PROC_ALL_PIDS, 0, NULL, 0);
	if(bytes <= 0)
		return NULL;
	size_t cap = (size_t)bytes / sizeof(pid_t) + 64; // processes may start between the two calls
	pid_t *pids = malloc(cap * sizeof *pids);
	proc_t *v = malloc(cap * sizeof *v);
	if(!pids || !v){
		free(pids);
		free(v);
		return NULL;
	}
	bytes = proc_listpids(PROC_ALL_PIDS, 0, pids, (int)(cap * sizeof *pids));
	size_t n = 0, np = bytes > 0 ? (size_t)bytes / sizeof(pid_t) : 0;
	struct rusage ch;
	int have_ch = !getrusage(RUSAGE_CHILDREN, &ch);
	for(size_t i = 0; i < np; i++){
		struct proc_taskallinfo ti;
		if(pids[i] <= 0 || proc_pidinfo(pids[i], PROC_PIDTASKALLINFO, 0, &ti, sizeof ti) != (int)sizeof ti)
			continue; // not ours to read, or already gone
		proc_t *p = &v[n++];
		p->pid = pids[i];
		p->ppid = (pid_t)ti.pbsd.pbi_ppid;
		p->rss_bytes = ti.ptinfo.pti_resident_size;
		p->cpu_us = abs_to_us(ti.ptinfo.pti_total_user + ti.ptinfo.pti_total_system, &tb);
		p->child_us = 0;
		if(have_ch && pids[i] == getpid())
			p->child_us = (uint64_t)(ch.ru_utime.tv_sec + ch.ru_stime.tv_sec) * US_PER_SEC
			            + (uint64_t)(ch.ru_utime.tv_usec + ch.ru_stime.tv_usec);
	}
	free(pids);
	*count = n;
	return v;
}

static void meminfo(lg_usage_host_t *out){
	uint64_t total = 0;
	size_t len = sizeof total;
	if(sysctlbyname("hw.memsize", &total, &len, NULL, 0) || !total)
		return;
	vm_statistics64_data_t vm;
	mach_msg_type_number_t cnt = HOST_VM_INFO64_COUNT;
	vm_size_t pg = 0;
	mach_port_t host = mach_host_self();
	kern_return_t kr = host_statistics64(host, HOST_VM_INFO64, (host_info64_t)&vm, &cnt);
	if(kr == KERN_SUCCESS && (host_page_size(host, &pg) != KERN_SUCCESS || !pg))
		pg = (vm_size_t)sysconf(_SC_PAGESIZE);
	mach_port_deallocate(mach_task_self(), host);
	if(kr != KERN_SUCCESS || !pg)
		return;
	out->mem_total = total;
	out->mem_available = ((uint64_t)vm.free_count + vm.inactive_count) * pg;
	out->have_mem = 1;
}

#elif defined(__FreeBSD__) || defined(__OpenBSD__) || defined(__NetBSD__)

/* the array a kern.proc sysctl returns; `slot` is where the element count goes in the name (-1 if it has none) */
static void *sysctl_list(int *mib, u_int nmib, int slot, size_t elem, size_t *count){
	for(int tries = 0; tries < 5; tries++){
		size_t len = 0;
		if(slot >= 0)
			mib[slot] = 0;
		if(sysctl(mib, nmib, NULL, &len, NULL, 0) < 0)
			return NULL;
		len += len / 4 + elem * 8; // processes may start between the two calls
		void *buf = malloc(len);
		if(!buf)
			return NULL;
		if(slot >= 0)
			mib[slot] = (int)(len / elem);
		if(sysctl(mib, nmib, buf, &len, NULL, 0) == 0){
			*count = len / elem;
			return buf;
		}
		free(buf);
		if(errno != ENOMEM)
			return NULL;
	}
	return NULL;
}

#if defined(__FreeBSD__)

static proc_t *list_procs(size_t *count){
	int mib[3] = { CTL_KERN, KERN_PROC, KERN_PROC_PROC }; // processes, not threads
	size_t n = 0;
	struct kinfo_proc *kp = sysctl_list(mib, 3, -1, sizeof *kp, &n);
	if(!kp)
		return NULL;
	proc_t *v = malloc((n ? n : 1) * sizeof *v);
	if(!v || (n && kp[0].ki_structsize != (int)sizeof *kp)){ // a different kernel/userland pairing: do not read it
		free(v);
		free(kp);
		return NULL;
	}
	long pg = sysconf(_SC_PAGESIZE);
	if(pg <= 0) pg = 4096;
	for(size_t i = 0; i < n; i++){
		v[i].pid = kp[i].ki_pid;
		v[i].ppid = kp[i].ki_ppid;
		v[i].cpu_us = kp[i].ki_runtime;
		v[i].child_us = (uint64_t)(kp[i].ki_childtime.tv_sec) * US_PER_SEC + (uint64_t)kp[i].ki_childtime.tv_usec;
		v[i].rss_bytes = kp[i].ki_rssize > 0 ? (uint64_t)kp[i].ki_rssize * (uint64_t)pg : 0;
	}
	free(kp);
	*count = n;
	return v;
}

static void meminfo(lg_usage_host_t *out){
	unsigned long total = 0;
	unsigned free_pg = 0, inactive = 0, cache = 0; // v_cache_count is gone from recent releases: optional
	size_t tl = sizeof total, fl = sizeof free_pg, il = sizeof inactive, cl = sizeof cache;
	if(sysctlbyname("hw.physmem", &total, &tl, NULL, 0) || !total)
		return;
	if(sysctlbyname("vm.stats.vm.v_free_count", &free_pg, &fl, NULL, 0)
	   || sysctlbyname("vm.stats.vm.v_inactive_count", &inactive, &il, NULL, 0))
		return;
	if(sysctlbyname("vm.stats.vm.v_cache_count", &cache, &cl, NULL, 0))
		cache = 0;
	long pg = sysconf(_SC_PAGESIZE);
	if(pg <= 0) pg = 4096;
	out->mem_total = total;
	out->mem_available = ((uint64_t)free_pg + inactive + cache) * (uint64_t)pg;
	out->have_mem = 1;
}

#else /* OpenBSD and NetBSD share the field names and differ in how the sysctl is asked */

#if defined(__NetBSD__)
typedef struct kinfo_proc2 kproc_t;
#define MIB_PROC CTL_KERN, KERN_PROC2, KERN_PROC_ALL, 0
#else
typedef struct kinfo_proc kproc_t;
#define MIB_PROC CTL_KERN, KERN_PROC, KERN_PROC_ALL, 0
#endif

static proc_t *list_procs(size_t *count){
	int mib[6] = { MIB_PROC, (int)sizeof(kproc_t), 0 };
	size_t n = 0;
	kproc_t *kp = sysctl_list(mib, 6, 5, sizeof *kp, &n);
	if(!kp)
		return NULL;
	proc_t *v = malloc((n ? n : 1) * sizeof *v);
	if(!v){
		free(kp);
		return NULL;
	}
	long pg = sysconf(_SC_PAGESIZE);
	if(pg <= 0) pg = 4096;
	for(size_t i = 0; i < n; i++){
		v[i].pid = (pid_t)kp[i].p_pid;
		v[i].ppid = (pid_t)kp[i].p_ppid;
		v[i].cpu_us = ((uint64_t)kp[i].p_uutime_sec + kp[i].p_ustime_sec) * US_PER_SEC
		            + kp[i].p_uutime_usec + kp[i].p_ustime_usec;
		v[i].child_us = (uint64_t)kp[i].p_uctime_sec * US_PER_SEC + kp[i].p_uctime_usec;
		v[i].rss_bytes = kp[i].p_vm_rssize > 0 ? (uint64_t)kp[i].p_vm_rssize * (uint64_t)pg : 0;
	}
	free(kp);
	*count = n;
	return v;
}

static void meminfo(lg_usage_host_t *out){
	int64_t total = 0;
	size_t tl = sizeof total;
	int hw[2] = { CTL_HW, HW_PHYSMEM64 };
	if(sysctl(hw, 2, &total, &tl, NULL, 0) || total <= 0)
		return;
#if defined(__NetBSD__)
	struct uvmexp_sysctl u;
	int vm[2] = { CTL_VM, VM_UVMEXP2 };
#else
	struct uvmexp u;
	int vm[2] = { CTL_VM, VM_UVMEXP };
#endif
	size_t ul = sizeof u;
	if(sysctl(vm, 2, &u, &ul, NULL, 0) || u.pagesize <= 0)
		return;
	out->mem_total = (uint64_t)total;
	out->mem_available = ((uint64_t)u.free + (uint64_t)u.inactive) * (uint64_t)u.pagesize;
	out->have_mem = 1;
}

#endif

#else

static proc_t *list_procs(size_t *count){
	(void)count;
	return NULL;
}

static void meminfo(lg_usage_host_t *out){
	(void)out;
}

#endif

static int proc_by_pid(const void *a, const void *b){
	pid_t x = ((const proc_t *)a)->pid, y = ((const proc_t *)b)->pid;
	return x < y ? -1 : x > y;
}

// is v[i] the root or a descendant of it; v is sorted by pid, so each parent is a binary search
static int in_tree(const proc_t *v, size_t n, size_t i, pid_t root){
	for(size_t steps = 0; steps < n; steps++){
		if(v[i].pid == root)
			return 1;
		proc_t key = { .pid = v[i].ppid };
		const proc_t *p = bsearch(&key, v, n, sizeof *v, proc_by_pid);
		if(!p)
			return 0;
		i = (size_t)(p - v);
	}
	return 0; // a parent cycle from a racy scan
}

static void tree_stats(pid_t root, lg_usage_host_t *out){
	size_t n = 0;
	proc_t *v = list_procs(&n);
	if(!v)
		return;
	qsort(v, n, sizeof *v, proc_by_pid);
	uint64_t cpu = 0, rss = 0;
	int found = 0;
	for(size_t i = 0; i < n; i++){
		if(!in_tree(v, n, i, root))
			continue;
		out->procs++;
		cpu += v[i].cpu_us;
		rss += v[i].rss_bytes;
		if(v[i].pid == root){
			cpu += v[i].child_us;
			found = 1;
		}
	}
	if(found){
		out->rss_bytes = rss;
		out->cpu_us = cpu;
		out->have_proc = 1;
	}
	free(v);
}

void lg_usage_host(const char *dir, pid_t root, lg_usage_host_t *out){
	memset(out, 0, sizeof *out);
	double l[3];
	if(getloadavg(l, 3) == 3){
		memcpy(out->load, l, sizeof l);
		out->have_load = 1;
	}
	meminfo(out);
	tree_stats(root > 0 ? root : getpid(), out);
	struct statvfs sv;
	if(dir && !statvfs(dir, &sv)){
		out->fs_free = (uint64_t)sv.f_bavail * sv.f_frsize;
		out->fs_total = (uint64_t)sv.f_blocks * sv.f_frsize;
		out->have_fs = 1;
	}
}
