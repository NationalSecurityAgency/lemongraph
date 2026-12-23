/* the initial-input boundary: the id of the txn after the first write txn that enables the job (so "as of the boundary"
 * is the initial input, derive's records included), set once and never moved */
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "graph_int.h"
#include "ingest.h"
#include "lg.h"
#include "db.h"
#include "value.h"

#include "opnhelp.h"
#include "check.h"
#include "tmphelp.h"
#include "jsonhelp.h"

static uint64_t boundary(lg_graph_t g){
	lg_graph_txn_t t = t_begin(g, NULL, DB_RDONLY);
	uint64_t b = 99;
	CHECK(t && 0 == lg_graph_txn_boundary(t, &b));
	lg_graph_txn_abort(t);
	return b;
}

static uint64_t nextid(lg_graph_t g){
	lg_graph_txn_t t = t_begin(g, NULL, DB_RDONLY);
	CHECK(t);
	uint64_t n = lg_graph_txn_next_id(t);
	lg_graph_txn_abort(t);
	return n;
}

static uint64_t lognext(lg_graph_t g){
	lg_graph_txn_t t = t_begin(g, NULL, DB_RDONLY);
	CHECK(t);
	uint64_t n = lg_graph_log_next_id(t);
	lg_graph_txn_abort(t);
	return n;
}

static void run(lg_graph_t g, const char *json){
	lg_graph_txn_t t = t_begin(g, NULL, 0);
	CHECK(t && 0 == t_ingest(t, json, 0) && 0 == lg_graph_txn_commit(t));
}

int main(void){
	char dir[256], path[300];
	snprintf(dir, sizeof dir, "%s/lg-boundary-XXXXXX", getenv("LG_TEST_TMP") ? getenv("LG_TEST_TMP") : "/tmp");
	t_tmpdir(dir);
	snprintf(path, sizeof path, "%s/g.db", dir);

	lg_graph_t g = t_open(NULL, path, LG_OPEN_CREATE, NULL);
	CHECK(g);
	lg_graph_txn_t txn = t_begin(g, NULL, 0);
	CHECK(txn);
	lg_graph_txn_abort(txn);

	/* never enabled: no boundary, however much is written; an explicit false does not arm it */
	CHECK(boundary(g) == 0);
	run(g, "{\"nodes\":[{\"type\":\"a\",\"value\":\"1\"}]}");
	run(g, "{\"config\":{\"enabled\":false},\"nodes\":[{\"type\":\"a\",\"value\":\"2\"}]}");
	CHECK(boundary(g) == 0);

	/* a txn id, not a log id: the two earlier txns are 1 and 2, so enabling in txn 3 puts the boundary at 4 */
	run(g, "{\"config\":{\"enabled\":true}}");
	CHECK(boundary(g) == 4);

	/* true then false in one txn does not arm it */
	lg_graph_close(g);
	CHECK(0 == unlink(path));
	g = t_open(NULL, path, LG_OPEN_CREATE, NULL);
	CHECK(g);
	txn = t_begin(g, NULL, 0);
	CHECK(txn && 0 == t_ingest(txn, "{\"config\":{\"enabled\":true}}", 0) && 0 == t_ingest(txn, "{\"config\":{\"enabled\":false}}", 0));
	CHECK(0 == lg_graph_txn_commit(txn));
	CHECK(boundary(g) == 0);

	/* a nested txn that aborts arms nothing; one that commits arms the outer commit */
	txn = t_begin(g, NULL, 0);
	lg_graph_txn_t sub = t_begin(g, txn, 0);
	CHECK(txn && sub && 0 == t_ingest(sub, "{\"config\":{\"enabled\":true}}", 0));
	lg_graph_txn_abort(sub);
	CHECK(0 == lg_graph_txn_commit(txn));
	CHECK(boundary(g) == 0);
	txn = t_begin(g, NULL, 0);
	sub = t_begin(g, txn, 0);
	CHECK(txn && sub && 0 == t_ingest(sub, "{\"config\":{\"enabled\":true}}", 0));
	CHECK(0 == lg_graph_txn_commit(sub));
	CHECK(0 == lg_graph_txn_commit(txn));
	CHECK(boundary(g) == 3); /* the first txn was the true-then-false one, the aborted nested one left no txn */

	/* atomic: initial input and the enable in one txn; derive's records are inside the boundary */
	lg_graph_close(g);
	CHECK(0 == unlink(path));
	g = t_open(NULL, path, LG_OPEN_CREATE, NULL);
	CHECK(g);
	run(g, "{\"config\":{\"enabled\":true},\"nodes\":[{\"type\":\"a\",\"value\":\"1\",\"$depth\":0},{\"type\":\"a\",\"value\":\"2\"}],"
	       "\"edges\":[{\"type\":\"e\",\"$cost\":1,\"$src\":{\"type\":\"a\",\"value\":\"1\"},\"$tgt\":{\"type\":\"a\",\"value\":\"2\"}}]}");
	uint64_t b = boundary(g);
	CHECK(b == 2 && b == nextid(g));
	CHECK(lognext(g) > 4); /* several records in the one txn: its log ids run well past its txn id */

	/* later writes, disable and re-enable never move it; it survives a reopen */
	run(g, "{\"nodes\":[{\"type\":\"a\",\"value\":\"3\"}]}");
	run(g, "{\"config\":{\"enabled\":false}}");
	run(g, "{\"config\":{\"enabled\":true}}");
	CHECK(boundary(g) == b && nextid(g) == b + 3);
	lg_graph_close(g);
	g = t_open(NULL, path, 0, NULL);
	CHECK(g && boundary(g) == b);
	lg_graph_close(g);

	/* a split closes the txn that enabled the job: the boundary is that txn + 1 even if nothing else is logged
	 * or more is written after the split */
	CHECK(0 == unlink(path));
	g = t_open(NULL, path, LG_OPEN_CREATE, NULL);
	CHECK(g);
	run(g, "{\"nodes\":[{\"type\":\"a\",\"value\":\"1\"}]}");
	txn = t_begin(g, NULL, 0);
	CHECK(txn && 0 == t_ingest(txn, "{\"config\":{\"enabled\":true}}", 0));
	CHECK(0 == lg_graph_txn_split(txn));
	CHECK(0 == lg_graph_txn_commit(txn));
	CHECK(boundary(g) == 3 && nextid(g) == 3);

	lg_graph_close(g);
	CHECK(0 == unlink(path));
	g = t_open(NULL, path, LG_OPEN_CREATE, NULL);
	CHECK(g);
	run(g, "{\"nodes\":[{\"type\":\"a\",\"value\":\"1\"}]}");
	txn = t_begin(g, NULL, 0);
	CHECK(txn && 0 == t_ingest(txn, "{\"config\":{\"enabled\":true}}", 0));
	CHECK(0 == lg_graph_txn_split(txn));
	CHECK(0 == t_ingest(txn, "{\"nodes\":[{\"type\":\"a\",\"value\":\"2\"}]}", 0));
	CHECK(0 == lg_graph_txn_commit(txn));
	CHECK(boundary(g) == 3 && nextid(g) == 4);
	lg_graph_close(g);

	unlink(path);
	snprintf(path, sizeof path, "%s/g.db-lock", dir);
	unlink(path);
	rmdir(dir);
	puts("ok");
	return 0;
}
