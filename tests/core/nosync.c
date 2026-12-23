/*
 * Linked into the C test binaries that use the core, never into lgd: a flush to disk returns at once. No test can observe
 * durability (that takes a power cut), and waiting for the disk on every commit was most of what the fault scenarios took.
 * Defining the libc names in the program binds every call in it, LMDB's included, here instead of to libc; the call sites
 * still run (fault injection works at the db layer, not on these calls). The black-box suite tests lgd, which flushes for real.
 *
 * Where LMDB and core/osal.h flush with fcntl(F_FULLFSYNC) (macOS), fcntl is wrapped too: that command succeeds at once and
 * every other one goes to the system's fcntl.
 */
#include <fcntl.h>
#include <unistd.h>

int fdatasync(int fd){
	(void)fd;
	return 0;
}

int fsync(int fd){
	(void)fd;
	return 0;
}

#ifdef F_FULLFSYNC
#include <dlfcn.h>
#include <stdarg.h>

int fcntl(int fd, int cmd, ...){
	if(cmd == F_FULLFSYNC)
		return 0;
	/* the one optional argument is an int or a pointer; passed on as a pointer-sized word, it reads back as either */
	va_list ap;
	va_start(ap, cmd);
	void *arg = va_arg(ap, void *);
	va_end(ap);
	int (*sys_fcntl)(int, int, ...);
	*(void **)&sys_fcntl = dlsym(RTLD_NEXT, "fcntl");
	return sys_fcntl(fd, cmd, arg);
}
#endif
