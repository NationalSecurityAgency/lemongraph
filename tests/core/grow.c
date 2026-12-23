/* Per-job size cap and grow-and-retry after MAP_FULL. Multi-process remap is handled by db.c's txn_begin. */
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
#include <unistd.h>

#include "graph_int.h"
#include "idhelp.h"
#include "lg.h"
#include "db.h"
#include "lmdb.h"

#include "opnhelp.h"
#include "check.h"
#include "tmphelp.h"

#define MB (1u << 20)
#define BLOB (2 * MB)
static const lg_graph_opts_t opts = { .pad_size = 1 * MB, .max_size = 16 * MB };

/* one request: a node carrying a unique 2 MB property. Returns LG_OK, or the error that ended the attempt (LG_E_AGAIN: the map is full). */
static lg_err_t write_once(lg_graph_t g, int i){
	lg_graph_txn_t txn = NULL;
	lg_err_t err = lg_graph_txn_begin(g, NULL, 0, &txn);
	if(err)
		return err;
	char name[16];
	int n = snprintf(name, sizeof name, "n%d", i);
	char *blob = malloc(BLOB);
	CHECK(blob);
	memset(blob, 'a' + i % 26, BLOB);
	memcpy(blob, name, n);
	lg_node_t *node = t_node_resolve(txn, "t", 1, name, n);
	lg_prop_t *p = node ? lg_graph_node_set(txn, node, "k", 1, blob, BLOB) : NULL;
	free(blob); lg_mem_free(node); lg_mem_free(p);
	err = lg_graph_txn_error(txn);
	if(err){
		lg_graph_txn_abort(txn);
		return err;
	}
	return lg_graph_txn_commit(txn);
}

/* the retry pattern a caller is expected to use */
static lg_err_t write_retry(lg_graph_t g, int i, int *grows){
	for(;;){
		lg_err_t r = write_once(g, i);
		if(LG_E_AGAIN != r)
			return r;
		r = lg_graph_grow(g);
		if(r)
			return r;
		(*grows)++;
	}
}

static int check_node(lg_graph_t g, int i){
	char name[16];
	int n = snprintf(name, sizeof name, "n%d", i);
	lg_graph_txn_t txn = t_begin(g, NULL, DB_RDONLY);
	CHECK(txn);
	lg_node_t *node = t_node_lookup(txn, "t", 1, name, n, 0);
	int ok = 0;
	if(node){
		lg_prop_t *p = lg_graph_node_get(txn, node, "k", 1, 0);
		if(p){
			size_t len;
			char *v = lg_graph_string(txn, p->val, &len);
			ok = v && len == BLOB && !memcmp(v, name, n) && v[BLOB - 1] == 'a' + i % 26;
			lg_mem_free(p);
		}
		lg_mem_free(node);
	}
	lg_graph_txn_abort(txn);
	return ok;
}

int main(void){
	char dir[] = "/tmp/lg-grow-XXXXXX", path[256];
	t_tmpdir(dir);
	snprintf(path, sizeof path, "%s/g.db", dir);

	lg_graph_t g = t_open(NULL, path, LG_OPEN_CREATE, &opts);
	CHECK(g);
	size_t start_map;
	CHECK(0 == db_get_mapsize((db_t)g, &start_map) && start_map <= opts.max_size);

	int grows = 0, i;
	for(i = 0; i < 3; i++)
		CHECK(0 == write_retry(g, i, &grows));
	CHECK(grows > 0); /* a 2 MB blob does not fit the 1 MB pad */
	size_t mid_map;
	CHECK(0 == db_get_mapsize((db_t)g, &mid_map) && mid_map > start_map);

	/* fill to the cap: must end with LG_E_FULL from the grow, never a crash, and earlier data stays intact */
	lg_err_t r = LG_OK;
	for(i = 3; i < 64 && !r; i++)
		r = write_retry(g, i, &grows);
	CHECK(LG_E_FULL == r);
	CHECK(i > 6); /* a 16 MB cap holds several 2 MB blobs */
	size_t end_map, disk;
	CHECK(0 == db_get_mapsize((db_t)g, &end_map) && end_map <= opts.max_size);
	CHECK(0 == db_size((db_t)g, &disk) && disk <= opts.max_size);
	for(int k = 0; k < 3; k++)
		CHECK(check_node(g, k));
	CHECK(LG_E_FULL == lg_graph_grow(g)); /* stays at the cap */

	/* grow refuses while a txn is open */
	lg_graph_txn_t txn = t_begin(g, NULL, DB_RDONLY);
	CHECK(txn && LG_E_BUSY == lg_graph_grow(g));
	lg_graph_txn_abort(txn);
	lg_graph_close(g);

	/* reopen keeps honoring the cap */
	g = t_open(NULL, path, 0, &opts);
	CHECK(g);
	CHECK(0 == db_get_mapsize((db_t)g, &end_map) && end_map <= opts.max_size);
	CHECK(check_node(g, 0));
	lg_graph_close(g);

	/* a cap below the file's size never maps less than the file */
	{
		const lg_graph_opts_t small = { .pad_size = 1 * MB, .max_size = 4 * MB };
		g = t_open(NULL, path, 0, &small);
		CHECK(g);
		CHECK(0 == db_get_mapsize((db_t)g, &end_map) && end_map >= disk);
		CHECK(check_node(g, 0) && check_node(g, 2));
		lg_graph_close(g);
	}

	/* a reader whose map is behind the file (another process grew it) remaps at its next txn; mode 0 meets that in a
	 * snapshot, mode 1 in a plain read txn */
	for(int mode = 0; mode < 2; mode++){
		char mpath[256];
		snprintf(mpath, sizeof mpath, "%s/m%d.db", dir, mode);
		g = t_open(NULL, mpath, LG_OPEN_CREATE, &opts);
		CHECK(g);
		lg_graph_close(g);
		int ready[2], go[2];
		CHECK(0 == pipe(ready) && 0 == pipe(go));
		pid_t kid = fork();
		CHECK(kid >= 0);
		if(!kid){
			close(ready[0]);
			close(go[1]);
			lg_graph_t c = t_open(NULL, mpath, LG_RDONLY, &opts);
			CHECK(c);
			char b = 1;
			CHECK(1 == write(ready[1], &b, 1));
			CHECK(1 == read(go[0], &b, 1));
			if(!mode){
				char spath[300];
				snprintf(spath, sizeof spath, "%s/m.snap", dir);
				int sfd = open(spath, O_WRONLY | O_CREAT | O_TRUNC, 0600);
				CHECK(sfd >= 0);
				CHECK(0 == lg_graph_snapshot_to_fd(c, sfd, 1));
				close(sfd);
			}
			CHECK(check_node(c, 0) && check_node(c, 1));
			lg_graph_close(c);
			_exit(0);
		}
		close(ready[1]);
		close(go[0]);
		char b;
		CHECK(1 == read(ready[0], &b, 1));
		g = t_open(NULL, mpath, 0, &opts);
		CHECK(g);
		int gr = 0;
		for(int k = 0; k < 2; k++)
			CHECK(0 == write_retry(g, k, &gr));
		CHECK(gr > 0);
		lg_graph_close(g);
		CHECK(1 == write(go[1], &b, 1));
		int st;
		CHECK(kid == waitpid(kid, &st, 0) && WIFEXITED(st) && 0 == WEXITSTATUS(st));
	}

	/* reader slots: with max_readers = 2 and two other processes holding read txns, a third cannot get in */
	{
		const lg_graph_opts_t ropts = { .max_readers = 2 };
		char rpath[256];
		snprintf(rpath, sizeof rpath, "%s/r.db", dir);
		g = t_open(NULL, rpath, LG_OPEN_CREATE, &ropts);
		CHECK(g);
		lg_graph_close(g);

		int ready[2], release[2];
		CHECK(0 == pipe(ready) && 0 == pipe(release));
		pid_t kids[2];
		for(int k = 0; k < 2; k++){
			kids[k] = fork();
			CHECK(kids[k] >= 0);
			if(!kids[k]){
				close(ready[0]);
				close(release[1]); /* else we would hold the write end open and never see EOF */
				lg_graph_t c = t_open(NULL, rpath, LG_RDONLY, &ropts);
				CHECK(c);
				lg_graph_txn_t rt = t_begin(c, NULL, DB_RDONLY);
				CHECK(rt);
				char b = 1;
				CHECK(1 == write(ready[1], &b, 1));
				(void)!read(release[0], &b, 1); /* returns once the parent closes its end */
				lg_graph_txn_abort(rt);
				lg_graph_close(c);
				_exit(0);
			}
		}
		close(ready[1]);
		close(release[0]);
		char bb[2];
		CHECK(1 == read(ready[0], &bb[0], 1) && 1 == read(ready[0], &bb[1], 1));
		CHECK(LG_E_READERS_FULL == t_open_err(NULL, rpath, LG_RDONLY, &ropts));
		close(release[1]); /* children finish; their slots free up */
		for(int k = 0; k < 2; k++){
			int st;
			CHECK(kids[k] == waitpid(kids[k], &st, 0) && WIFEXITED(st) && 0 == WEXITSTATUS(st));
		}
		g = t_open(NULL, rpath, LG_RDONLY, &ropts);
		CHECK(g);
		lg_graph_close(g);
	}

	t_rmtree(dir);
	puts("ok");
	return 0;
}
