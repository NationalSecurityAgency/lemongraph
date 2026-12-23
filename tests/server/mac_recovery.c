/* Crash and lock-format regressions for the macOS OFD backend. */
#ifdef __APPLE__
#include <fcntl.h>
#include <poll.h>
#include <pthread.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/mman.h>
#include <sys/wait.h>
#include <unistd.h>

#include "check.h"
#include "tmphelp.h"
#include "job.h"
#include "lmdb.h"
#define MDB_OWNERDEAD 123456 /* private test value for the upstreamable helper */
#include "lmdb_ofd.h"

static void *abandon_mutex(void *ud){
	mdb_mutexref_t m = ud;
	if(mdb_ofd_wait(m)) return (void *)1;
	return NULL; /* pthread's key destructor releases the OFD lock, but not its owner marker */
}

static void thread_owner_death(void){
	char name[] = "/tmp/lg-ofd-thread-XXXXXX";
	int fd = mkstemp(name);
	CHECK(fd >= 0 && !unlink(name));
	volatile int marker = 0;
	mdb_mutex_t m = {{ 0 }};
	CHECK(!mdb_ofd_init(m, fd, MDB_OFD_RBYTE, &marker));
	pthread_t thread;
	CHECK(!pthread_create(&thread, NULL, abandon_mutex, m));
	void *rc;
	CHECK(!pthread_join(thread, &rc) && !rc && marker == 1);
	CHECK(mdb_ofd_wait(m) == MDB_OWNERDEAD);
	mdb_ofd_post(m);
	CHECK(marker == 0);
	mdb_ofd_destroy(m);
	close(fd);
}

typedef struct {
	MDB_env *env;
	int active;
} writers_t;

static void *write_loops(void *ud){
	writers_t *w = ud;
	for(int i = 0; i < 80; i++){
		MDB_txn *txn;
		if(mdb_txn_begin(w->env, NULL, 0, &txn)) return (void *)1;
		if(__atomic_add_fetch(&w->active, 1, __ATOMIC_SEQ_CST) != 1){
			__atomic_sub_fetch(&w->active, 1, __ATOMIC_SEQ_CST);
			mdb_txn_abort(txn);
			return (void *)1;
		}
		usleep(500);
		__atomic_sub_fetch(&w->active, 1, __ATOMIC_SEQ_CST);
		mdb_txn_abort(txn);
	}
	return NULL;
}

static void same_env_threads(const char *dir){
	char path[384];
	snprintf(path, sizeof path, "%s/thread.db", dir);
	writers_t w = { 0 };
	CHECK(!mdb_env_create(&w.env));
	CHECK(!mdb_env_open(w.env, path, MDB_NOSUBDIR, 0600));
	pthread_t threads[4];
	for(size_t i = 0; i < 4; i++) CHECK(!pthread_create(&threads[i], NULL, write_loops, &w));
	for(size_t i = 0; i < 4; i++){
		void *rc;
		CHECK(!pthread_join(threads[i], &rc) && !rc);
	}
	CHECK(!w.active);
	mdb_env_close(w.env);
}

static void make_job(const char *dir, const char *id){
	lg_t *lg = lg_new();
	CHECK(lg && !lg_set_dir(lg, dir));
	lg_job_new_t *nj;
	CHECK(!lg_job_new(lg, id, NULL, &nj));
	CHECK(!lg_job_publish(nj, NULL));
	lg_free(lg);
}

static pid_t holder(const char *dir, const char *id, int writer, int stay, int *ready){
	int p[2];
	CHECK(!pipe(p));
	pid_t pid = fork();
	CHECK(pid >= 0);
	if(!pid){
		close(p[0]);
		lg_t *lg = lg_new();
		if(!lg || lg_set_dir(lg, dir)) _exit(2);
		lg_graph_t g;
		if(lg_job_open(lg, id, writer ? 0 : LG_RDONLY, NULL, NULL, &g)) _exit(3);
		lg_graph_txn_t txn = NULL;
		if(writer && lg_graph_txn_begin(g, NULL, 0, &txn)) _exit(4);
		if(write(p[1], "r", 1) != 1) _exit(5);
		if(stay) for(;;) pause();
		if(txn) lg_graph_txn_abort(txn);
		lg_graph_close(g);
		lg_free(lg);
		_exit(0);
	}
	close(p[1]);
	*ready = p[0];
	return pid;
}

static void await_ready(int fd){
	struct pollfd p = { fd, POLLIN, 0 };
	CHECK(poll(&p, 1, 10000) == 1);
	char c;
	CHECK(read(fd, &c, 1) == 1 && c == 'r');
	close(fd);
}

static void killed(pid_t pid){
	int st;
	CHECK(!kill(pid, SIGKILL));
	CHECK(waitpid(pid, &st, 0) == pid && WIFSIGNALED(st) && WTERMSIG(st) == SIGKILL);
}

/* The patch keeps the SysV-shaped lock header's reader owner marker at offset 24.
 * Simulate a process dying between marking ownership and releasing its byte lock,
 * without adding test-only hooks to the upstreamable LMDB patch. */
static pid_t reader_owner(const char *path, int *ready){
	int p[2];
	CHECK(!pipe(p));
	pid_t pid = fork();
	CHECK(pid >= 0);
	if(!pid){
		close(p[0]);
		char name[384];
		snprintf(name, sizeof name, "%s-lock", path);
		int fd = open(name, O_RDWR);
		if(fd < 0) _exit(2);
		struct flock fl = { .l_type = F_WRLCK, .l_whence = SEEK_SET,
		                    .l_start = (off_t)1 << 32, .l_len = 1 };
		if(fcntl(fd, F_OFD_SETLKW, &fl)) _exit(3);
		char *m = mmap(NULL, 64, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
		if(m == MAP_FAILED) _exit(4);
		*(volatile int *)(m + 24) = 1;
		if(write(p[1], "r", 1) != 1) _exit(5);
		for(;;) pause();
	}
	close(p[1]);
	*ready = p[0];
	return pid;
}

int main(void){
	char dir[256];
	snprintf(dir, sizeof dir, "%s/lg-ofd-recover-XXXXXX", getenv("LG_TEST_TMP") ? getenv("LG_TEST_TMP") : "/tmp");
	t_tmpdir(dir);
	const char *a = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa";
	const char *b = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb";
	make_job(dir, a);
	make_job(dir, b);
	char path[384];
	snprintf(path, sizeof path, "%s/%s.db", dir, a);

	int fd;
	pid_t same = holder(dir, a, 0, 1, &fd);
	await_ready(fd);
	/* A stock POSIX-semaphore client must refuse an active OFD lockfile. */
	pid_t stock = fork();
	CHECK(stock >= 0);
	if(!stock){
		execl(MDB_STOCK_PROBE, MDB_STOCK_PROBE, path, (char *)NULL);
		_exit(6);
	}
	int status;
	CHECK(waitpid(stock, &status, 0) == stock && WIFEXITED(status) && WEXITSTATUS(status) == 0);

	pid_t other = holder(dir, b, 0, 1, &fd);
	await_ready(fd);
	pid_t dead = holder(dir, a, 1, 1, &fd);
	await_ready(fd);
	killed(dead);
	pid_t next = holder(dir, a, 1, 0, &fd);
	await_ready(fd); /* writer recovers while the other processes keep their jobs open */
	CHECK(waitpid(next, &status, 0) == next && WIFEXITED(status) && WEXITSTATUS(status) == 0);

	/* The reader-table lock has the same owner-death repair path. */
	lg_t *lg = lg_new();
	CHECK(lg && !lg_set_dir(lg, dir));
	lg_graph_t g;
	CHECK(!lg_job_open(lg, a, LG_RDONLY, NULL, NULL, &g));
	pid_t reader = reader_owner(path, &fd);
	await_ready(fd);
	killed(reader);
	lg_graph_txn_t txn;
	CHECK(!lg_graph_txn_begin(g, NULL, LG_RDONLY, &txn));
	lg_graph_txn_abort(txn);
	lg_graph_close(g);
	lg_free(lg);

	CHECK(!kill(same, 0) && !kill(other, 0));
	killed(same);
	killed(other);
	/* Removing a lockfile after every opener closes leaves no semaphore behind. */
	char lock[390];
	snprintf(lock, sizeof lock, "%s-lock", path);
	CHECK(!unlink(lock));
	pid_t reopened = holder(dir, a, 1, 0, &fd);
	await_ready(fd);
	CHECK(waitpid(reopened, &status, 0) == reopened && WIFEXITED(status) && WEXITSTATUS(status) == 0);
	same_env_threads(dir);
	thread_owner_death();
	t_rmtree(dir);
	puts("mac_recovery ok");
	return 0;
}
#else
#include <stdio.h>
int main(void){ puts("mac_recovery skipped: non-macOS"); return 0; }
#endif
