/* An open that races a delete, with the windows in db_be_open hit on purpose (the fault-injection build's open hook;
 * tests/core/jobrace.c churns the same races at random). The job is deleted, and made again under the same id, after the
 * open found the file and before it locked it: the open finds no job and the new job stays as it is. Deleted alone: the
 * open finds none and makes nothing. While LMDB opens the file by name again: a delete waits for the open. */
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

#include "job.h"
#include "db.h"
#include "db_ns.h"
#include "jobhelp.h"

#include "opnhelp.h"
#include "check.h"
#include "tmphelp.h"

#define ID "00000001-0000-4000-8000-000000000000"

typedef struct {
	lg_t *other; // the deleting side's handle
	int stage, recreate, fired;
	struct stat made; // the job made again in the window
	pthread_t deleter;
	int deleted; // the waiting delete's result, set when it returns
} race_t;

static int is_the_job(const char *path){
	size_t n = strlen(path), k = strlen("/" ID ".db");
	return n >= k && !strcmp(path + n - k, "/" ID ".db");
}

static void *delete_job(void *ud){
	race_t *r = ud;
	int rc = lg_job_delete(r->other, ID);
	__atomic_store_n(&r->deleted, rc == LG_OK ? 1 : -1, __ATOMIC_SEQ_CST);
	return NULL;
}

static void act(int stage, const char *path, void *ud){
	race_t *r = ud;
	if(stage != r->stage || r->fired || !is_the_job(path)) // the hook also sees the temporary files of a create
		return;
	r->fired = 1;
	if(DB_FI_OPENED == stage){
		CHECK(LG_OK == lg_job_delete(r->other, ID));
		if(r->recreate){
			CHECK(LG_OK == t_job_create(r->other, ID, NULL, NULL, NULL, NULL));
			CHECK(!stat(path, &r->made));
		}
		return;
	}
	/* locked: a delete cannot take the file now, and one that tries waits */
	int fd = open(path, O_RDONLY);
	CHECK(fd >= 0);
	CHECK(flock(fd, LOCK_EX | LOCK_NB) && EWOULDBLOCK == errno);
	close(fd);
	CHECK(!pthread_create(&r->deleter, NULL, delete_job, r));
	struct timespec ts = { 0, 100 * 1000000 };
	nanosleep(&ts, NULL);
	CHECK(!__atomic_load_n(&r->deleted, __ATOMIC_SEQ_CST));
}

/* the names in dir, other than . and .., must be exactly the n given */
static void dir_holds(const char *dir, const char **names, size_t n){
	DIR *d = opendir(dir);
	CHECK(d);
	size_t seen = 0;
	struct dirent *e;
	while((e = readdir(d))){
		if(!strcmp(e->d_name, ".") || !strcmp(e->d_name, ".."))
			continue;
		int known = 0;
		for(size_t i = 0; i < n; i++)
			known |= !strcmp(e->d_name, names[i]);
		if(!known)
			fprintf(stderr, "openrace: unexpected %s\n", e->d_name);
		CHECK(known);
		seen++;
	}
	closedir(d);
	CHECK(seen == n);
}

static void one(unsigned flags, int stage, int recreate){
	char dir[256]; /* LG_TEST_TMP picks the filesystem under test */
	snprintf(dir, sizeof dir, "%s/lg-openrace-XXXXXX", getenv("LG_TEST_TMP") ? getenv("LG_TEST_TMP") : "/tmp");
	t_tmpdir(dir);
	lg_t *lg = lg_new(), *other = lg_new();
	CHECK(!lg_set_dir(lg, dir) && !lg_set_dir(other, dir));
	CHECK(LG_OK == t_job_create(lg, ID, NULL, NULL, NULL, NULL));
	char path[DB_NS_PATH_MAX];
	CHECK(LG_OK == lg_job_path(lg, path, sizeof path, ID));

	race_t r = { .other = other, .stage = stage, .recreate = recreate };
	db_fi_open_hook(act, &r);
	lg_graph_t g = NULL;
	int rc = lg_job_open(lg, ID, flags, NULL, NULL, &g);
	db_fi_open_hook(NULL, NULL);
	CHECK(r.fired);

	if(DB_FI_OPENED == stage){
		CHECK(LG_E_NOT_FOUND == rc && !g);
		if(recreate){
			/* the job made in the window is the one under the name, untouched */
			struct stat now;
			CHECK(!stat(path, &now) && now.st_ino == r.made.st_ino && now.st_dev == r.made.st_dev);
			CHECK(LG_OK == lg_job_open(lg, ID, LG_RDONLY, NULL, NULL, &g));
			lg_graph_close(g);
			const char *names[] = { ID ".db", ID ".db-lock" };
			dir_holds(dir, names, 2);
		}else{
			CHECK(!lg_job_exists(lg, ID)); // nothing made under the deleted name
			dir_holds(dir, NULL, 0);
		}
	}else{
		/* the open got the job; the delete went ahead once it had, and the open graph still reads */
		CHECK(LG_OK == rc && g);
		CHECK(!pthread_join(r.deleter, NULL));
		CHECK(1 == r.deleted);
		CHECK(!lg_job_exists(lg, ID));
		lg_graph_txn_t t = t_begin(g, NULL, LG_RDONLY);
		CHECK(t);
		lg_graph_txn_abort(t);
		lg_graph_close(g);
		dir_holds(dir, NULL, 0);
	}
	lg_free(other);
	lg_free(lg);
	t_rmtree(dir);
}

int main(void){
	const unsigned modes[] = { LG_RDONLY, 0 };
	for(size_t m = 0; m < 2; m++){
		one(modes[m], DB_FI_OPENED, 1);
		one(modes[m], DB_FI_OPENED, 0);
		one(modes[m], DB_FI_LOCKED, 0);
	}
	puts("openrace ok");
	return 0;
}
