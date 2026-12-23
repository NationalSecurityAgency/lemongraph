/* Job store under contention: several processes race to create one id, then to create/open/delete it.
 * Exactly one creator wins each id, a loser never replaces the winner, and nothing is left behind. */
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <sched.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#include "job.h"
#include "db.h"
#include "jobhelp.h"

#include "opnhelp.h"
#include "check.h"
#include "tmphelp.h"

enum { WORKERS = 6, ROUNDS = 40, CHURN = 300 };

typedef struct {
	int arrived[ROUNDS];                /* barrier per round */
	int result[ROUNDS][WORKERS];        /* lg_job_create result per worker */
	int churn_created, churn_deleted;   /* successful ops in the churn phase */
	int churn_bad;                      /* results outside the allowed set, or a job that would not read */
} shared_t;

static shared_t *sh;
static const char *dir;

static void round_id(int r, char *out){
	snprintf(out, LG_JOB_ID_MAX + 1, "%08x-0000-4000-8000-000000000000", r + 1);
}

static lg_err_t init_owner(lg_graph_txn_t txn, void *ud){
	const char *roles = ud;
	return lg_graph_roles_set(txn, roles, strlen(roles));
}

/* a worker that died before arriving would leave the rest spinning forever; give up so the parent sees the failure */
static void barrier(int *counter){
	struct timespec t0, t;
	clock_gettime(CLOCK_MONOTONIC, &t0);
	__atomic_add_fetch(counter, 1, __ATOMIC_SEQ_CST);
	while(__atomic_load_n(counter, __ATOMIC_SEQ_CST) < WORKERS){
		sched_yield();
		clock_gettime(CLOCK_MONOTONIC, &t);
		if(t.tv_sec - t0.tv_sec > 30){
			fprintf(stderr, "jobrace: barrier timed out (a worker died?)\n");
			_exit(1);
		}
	}
}

static int open_as(lg_t *lg, const char *id, const char *user, lg_graph_t *g){
	const void *roles[1] = { "own" };
	size_t rl[1] = { 3 };
	lg_creds_t c = { user, strlen(user), roles, rl, 1 };
	return lg_job_open(lg, id, LG_RDONLY, NULL, &c, g);
}

static void bad(void){ __atomic_add_fetch(&sh->churn_bad, 1, __ATOMIC_SEQ_CST); }

static void bad_result(const char *op, int w, int i, int rc){
	fprintf(stderr, "jobrace: worker %d churn %d %s: %s (%d)\n", w, i, op, lg_err_name(rc), rc);
	bad();
}

static void worker(int w){
	lg_t *lg = lg_new();
	CHECK(!lg_set_dir(lg, dir));
	char user[16], roles[64], id[LG_JOB_ID_MAX + 1];
	snprintf(user, sizeof user, "w%d", w);
	snprintf(roles, sizeof roles, "{\"%s\":[\"own\"]}", user);
	for(int r = 0; r < ROUNDS; r++){
		round_id(r, id);
		barrier(&sh->arrived[r]);
		sh->result[r][w] = t_job_create(lg, id, NULL, init_owner, roles, NULL);
	}
	/* churn one id: create, open and delete in an order that differs per worker. Opens are read-only or read-write: one
	 * that races a delete opens the job or finds none, and never removes, makes or stamps a job file of its own. */
	round_id(ROUNDS + 1, id);
	unsigned seed = (unsigned)w * 2654435761u + 1;
	for(int i = 0; i < CHURN; i++){
		seed = seed * 1103515245u + 12345u;
		switch((seed >> 16) % 3){
		case 0: {
			int rc = t_job_create(lg, id, NULL, init_owner, roles, NULL);
			if(rc == 0) __atomic_add_fetch(&sh->churn_created, 1, __ATOMIC_SEQ_CST);
			else if(rc != LG_E_EXISTS) bad_result("create", w, i, rc);
			break;
		}
		case 1: {
			lg_graph_t g = NULL;
			int rc = lg_job_open(lg, id, (seed >> 24) & 1 ? LG_RDONLY : 0, NULL, NULL, &g);
			if(rc == 0){
				lg_graph_txn_t t = t_begin(g, NULL, DB_RDONLY);
				if(!t){
					fprintf(stderr, "jobrace: worker %d churn %d read transaction failed\n", w, i);
					bad();
				}else
					lg_graph_txn_abort(t);
				lg_graph_close(g);
			}else if(rc != LG_E_NOT_FOUND)
				bad_result("open", w, i, rc);
			break;
		}
		default: {
			int rc = lg_job_delete(lg, id);
			if(rc == 0) __atomic_add_fetch(&sh->churn_deleted, 1, __ATOMIC_SEQ_CST);
			else if(rc != LG_E_NOT_FOUND) bad_result("delete", w, i, rc);
		}
		}
	}
	lg_free(lg);
	_exit(0);
}

int main(void){
	char tmpl[256]; /* LG_TEST_TMP picks the filesystem under test */
	snprintf(tmpl, sizeof tmpl, "%s/lg-jobrace-XXXXXX", getenv("LG_TEST_TMP") ? getenv("LG_TEST_TMP") : "/tmp");
	t_tmpdir(tmpl);
	dir = tmpl;
	sh = mmap(NULL, sizeof *sh, PROT_READ | PROT_WRITE, MAP_SHARED | MAP_ANONYMOUS, -1, 0);
	CHECK(sh != MAP_FAILED);
	fflush(NULL);
	pid_t pids[WORKERS];
	for(int w = 0; w < WORKERS; w++){
		pids[w] = fork();
		CHECK(pids[w] >= 0);
		if(!pids[w])
			worker(w);
	}
	for(int w = 0; w < WORKERS; w++){
		int st;
		CHECK(waitpid(pids[w], &st, 0) == pids[w]);
		CHECK(WIFEXITED(st) && WEXITSTATUS(st) == 0);
	}

	lg_t *lg = lg_new();
	CHECK(!lg_set_dir(lg, dir));
	for(int r = 0; r < ROUNDS; r++){
		char id[LG_JOB_ID_MAX + 1];
		round_id(r, id);
		int winner = -1;
		for(int w = 0; w < WORKERS; w++){
			if(sh->result[r][w] == 0){
				CHECK(winner < 0);
				winner = w;
			}else
				CHECK(sh->result[r][w] == LG_E_EXISTS);
		}
		CHECK(winner >= 0);
		/* the stored owner is the winner's: only that user can open it, so no loser replaced it */
		for(int w = 0; w < WORKERS; w++){
			char user[16];
			snprintf(user, sizeof user, "w%d", w);
			lg_graph_t g = NULL;
			int rc = open_as(lg, id, user, &g);
			CHECK(rc == (w == winner ? 0 : LG_E_NOT_FOUND));
			if(g) lg_graph_close(g);
		}
	}

	/* churn: creates minus deletes is the one job that is left, or none */
	char id[LG_JOB_ID_MAX + 1];
	round_id(ROUNDS + 1, id);
	lg_graph_t g = NULL;
	int rc = lg_job_open(lg, id, LG_RDONLY, NULL, NULL, &g);
	CHECK(rc == 0 || rc == LG_E_NOT_FOUND);
	if(g) lg_graph_close(g);
	CHECK(sh->churn_bad == 0);
	CHECK(sh->churn_created - sh->churn_deleted == (rc == 0));

	/* no temp or tombstone files survive, and there is one db per winner */
	DIR *d = opendir(dir);
	struct dirent *e;
	size_t dbs = 0;
	CHECK(d);
	while((e = readdir(d))){
		CHECK(strncmp(e->d_name, ".tmp.", 5) && strncmp(e->d_name, ".del.", 5));
		size_t n = strlen(e->d_name);
		if(n > 3 && !strcmp(e->d_name + n - 3, ".db"))
			dbs++;
	}
	closedir(d);
	CHECK(dbs == (size_t)ROUNDS + (rc == 0));
	lg_free(lg);

	t_rmtree(tmpl);
	puts("ok");
	return 0;
}
