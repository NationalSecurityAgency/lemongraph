/* SPDX-License-Identifier: OLDAP-2.8 */
/* macOS OFD locks for LMDB. This file is offered under the OpenLDAP Public License,
 * Version 2.8 (third_party/lmdb/LICENSE) for direct incorporation by LMDB. */
#ifndef LG_LMDB_OFD_H
#define LG_LMDB_OFD_H

/* Byte zero belongs to LMDB's open/close lock; byte pid belongs to its reader
 * liveness lock. Keep both mutexes well beyond the range of a pid_t. */
#define MDB_OFD_RBYTE ((off_t)1 << 32)
#define MDB_OFD_WBYTE (MDB_OFD_RBYTE + 1)

typedef struct mdb_mutex {
	int fd;
	off_t byte;
	volatile int *locked;
	pthread_mutex_t local; /* OFD locks on the same open description do not conflict */
	pthread_key_t owner;   /* a dying thread must release its local mutex */
	int initialized;
} mdb_mutex_t[1], *mdb_mutexref_t;

static void
mdb_ofd_unlock_fd(mdb_mutexref_t m)
{
	struct flock fl = { .l_type = F_UNLCK, .l_whence = SEEK_SET,
	                    .l_start = m->byte, .l_len = 1 };
	int rc;
	do { rc = fcntl(m->fd, F_OFD_SETLK, &fl); } while (rc == -1 && errno == EINTR);
	/* Never leave an acquired lock stranded in a live process. */
	if (rc) abort();
}

static void
mdb_ofd_thread_exit(void *arg)
{
	mdb_mutexref_t m = arg;
	/* Keep *locked set: if the thread was in LMDB's critical section,
	 * the next acquirer needs to run its existing owner-death repair. */
	mdb_ofd_unlock_fd(m);
	if (pthread_mutex_unlock(&m->local)) abort();
}

static int
mdb_ofd_init(mdb_mutexref_t m, int fd, off_t byte, volatile int *locked)
{
	/* Fail at env_open, not at the first writer, on kernels without OFD locks. */
	struct flock fl = { .l_type = F_WRLCK, .l_whence = SEEK_SET,
	                    .l_start = byte, .l_len = 1 };
	if (fcntl(fd, F_OFD_GETLK, &fl) == -1) return errno;
	int rc = pthread_mutex_init(&m->local, NULL);
	if (rc) return rc;
	rc = pthread_key_create(&m->owner, mdb_ofd_thread_exit);
	if (rc) {
		pthread_mutex_destroy(&m->local);
		return rc;
	}
	m->fd = fd;
	m->byte = byte;
	m->locked = locked;
	m->initialized = 1;
	return 0;
}

static void
mdb_ofd_destroy(mdb_mutexref_t m)
{
	if (m->initialized) {
		pthread_key_delete(m->owner);
		pthread_mutex_destroy(&m->local);
		m->initialized = 0;
	}
}

static int
mdb_ofd_wait(mdb_mutexref_t m)
{
	struct flock fl = { .l_type = F_WRLCK, .l_whence = SEEK_SET,
	                    .l_start = m->byte, .l_len = 1 };
	int rc = pthread_mutex_lock(&m->local);
	if (rc) return rc;
	/* Register cleanup before the blocking syscall, so cancellation while
	 * waiting cannot strand the process-local mutex. */
	rc = pthread_setspecific(m->owner, m);
	if (rc) {
		pthread_mutex_unlock(&m->local);
		return rc;
	}
	do { rc = fcntl(m->fd, F_OFD_SETLKW, &fl); } while (rc == -1 && errno == EINTR);
	if (rc == -1) {
		rc = errno;
		if (pthread_setspecific(m->owner, NULL)) abort();
		pthread_mutex_unlock(&m->local);
		return rc;
	}
	rc = *m->locked ? MDB_OWNERDEAD : 0;
	*m->locked = 1;
	return rc;
}

static void
mdb_ofd_post(mdb_mutexref_t m)
{
	/* The caller has completed the protected operation before clearing its
	 * marker. A failed unlock is fatal; abort closes the descriptor. */
	*m->locked = 0;
	mdb_ofd_unlock_fd(m);
	if (pthread_setspecific(m->owner, NULL) || pthread_mutex_unlock(&m->local)) abort();
}
#endif
