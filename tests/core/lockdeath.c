/* A writer dying with LMDB's interprocess lock held must not strand a second, already-open environment.
 * The surviving writer must make progress; the dead writer's uncommitted work must not appear. */
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/wait.h>
#include <unistd.h>

#include "lg.h"
#include "opnhelp.h"
#include "check.h"
#include "tmphelp.h"

static void send_byte(int fd){ CHECK(write(fd, "x", 1) == 1); }
static void recv_byte(int fd){ char c; CHECK(read(fd, &c, 1) == 1 && c == 'x'); }

static void survivor(const char *path, int ready, int go){
	alarm(20);
	lg_graph_t g = t_open(NULL, path, 0, NULL);
	CHECK(g);
	send_byte(ready); /* hold this environment open across the writer's death */
	recv_byte(go);
	alarm(10); /* a stranded lock fails the test instead of hanging the test suite */
	lg_graph_txn_t t = t_begin(g, NULL, 0);
	CHECK(t);
	lg_prop_t *p = lg_graph_set_json(t, "survivor", 8, "1", 1);
	CHECK(p);
	lg_mem_free(p);
	CHECK(!lg_graph_txn_commit(t));
	lg_graph_close(g);
	_exit(0);
}

static void writer(const char *path, int ready){
	alarm(20);
	lg_graph_t g = t_open(NULL, path, 0, NULL);
	CHECK(g);
	lg_graph_txn_t t = t_begin(g, NULL, 0);
	CHECK(t);
	lg_prop_t *p = lg_graph_set_json(t, "uncommitted", 11, "1", 1);
	CHECK(p);
	lg_mem_free(p);
	send_byte(ready); /* writer transaction and its LMDB lock are still held */
	for(;;) pause();
}

int main(void){
	char dir[] = "/tmp/lg-lockdeath-XXXXXX", path[256];
	t_tmpdir(dir);
	CHECK(snprintf(path, sizeof path, "%s/g.db", dir) < (int)sizeof path);
	lg_graph_t g = t_open(NULL, path, LG_OPEN_CREATE, NULL);
	CHECK(g);
	lg_graph_close(g); /* do not inherit an open LMDB environment across fork */

	int ready[2], go[2];
	CHECK(!pipe(ready) && !pipe(go));
	pid_t b = fork();
	CHECK(b >= 0);
	if(!b){
		close(ready[0]); close(go[1]);
		survivor(path, ready[1], go[0]);
	}
	close(go[0]);
	recv_byte(ready[0]);
	pid_t a = fork();
	CHECK(a >= 0);
	if(!a){
		close(ready[0]); close(go[1]);
		writer(path, ready[1]);
	}
	close(ready[1]);
	recv_byte(ready[0]);
	close(ready[0]);
	CHECK(!kill(a, SIGKILL));
	int st;
	CHECK(waitpid(a, &st, 0) == a && WIFSIGNALED(st) && WTERMSIG(st) == SIGKILL);
	send_byte(go[1]);
	close(go[1]);
	CHECK(waitpid(b, &st, 0) == b);
	if(!WIFEXITED(st) || WEXITSTATUS(st)){
		fprintf(stderr, "lockdeath: surviving writer %s (status %d)\n",
		        WIFSIGNALED(st) && WTERMSIG(st) == SIGALRM ? "timed out waiting for the lock" : "failed", st);
		/* All other openers are gone; an exclusive reopen resets orphaned named semaphores. */
		lg_graph_t cleanup = t_open(NULL, path, 0, NULL);
		if(cleanup) lg_graph_close(cleanup);
		t_rmtree(dir);
		return 1;
	}

	g = t_open(NULL, path, 0, NULL);
	CHECK(g);
	lg_graph_txn_t t = t_begin(g, NULL, LG_RDONLY);
	CHECK(t);
	lg_prop_t *p = lg_graph_get(t, "survivor", 8, 0);
	lg_prop_t *orphan = lg_graph_get(t, "uncommitted", 11, 0);
	CHECK(p && !orphan && !lg_graph_txn_error(t));
	lg_mem_free(p);
	lg_graph_txn_abort(t);
	lg_graph_close(g);
	t_rmtree(dir);
	puts("lockdeath ok");
	return 0;
}
