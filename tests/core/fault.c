/*
 * Fault-injection harness: run a fixed write scenario, failing the Nth injectable LMDB call, for every N
 * and several error codes (-k runs a fixed share of those trials, see sampled). Each trial runs in a forked child, so an
 * assert()/abort is a recorded crash.
 *
 * Verdict per trial:
 *   crash  - the child died on a signal (an assert or a wild access on an error path)
 *   clean  - the scenario reported failure and a fresh reopen shows none of the txn's data
 *   done   - the scenario reported success and a fresh reopen shows all of it
 *   bad    - anything else: partial data, success reported with missing data, failure with data present
 * Exit status is nonzero if any trial was crash or bad.
 */
#include <sys/resource.h>
#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
#include <unistd.h>

#define T_QUIET 1 /* an injected fault makes an open or begin fail on purpose */
#include "export.h"
#include "opnhelp.h"
#include "lmdb.h"
#include "idhelp.h"
#include "keys.h"
#include "flow_int.h"
#include "import.h"
#include "lg.h"
#include "lgql.h"
#include "graph_int.h"
#include "splice.h"
#include "value.h"
#include "tmphelp.h"

#define CLEAN_FAIL 10

static int verbose;
static size_t extra_nodes; /* nodes a concurrent companion process committed (multi-process scenarios) */

/* the scenario: a committed baseline node X, then one txn adding Y, Z, an edge, a property and flows of two adapters */

static int baseline(const char *path){
	lg_graph_t g = t_open(NULL, path, LG_OPEN_CREATE, NULL);
	if(!g) return -1;
	lg_graph_txn_t txn = t_begin(g, NULL, 0);
	if(!txn) return -1;
	lg_node_t *x = t_node_resolve(txn, "t", 1, "X", 1);
	if(!x) return -1;
	lg_mem_free(x);
	int r = lg_graph_txn_commit(txn);
	lg_graph_close(g);
	return r;
}

/* how many flows the adapter has (0 when none) and the primary's limit; -1 on a read failure */
static int flows_of(lg_graph_txn_t txn, const char *adapter, int *n, uint32_t *limit){
	lg_flow_iter_t *fi = NULL;
	const lg_flow_info_t *f;
	*n = 0;
	*limit = 0;
	lg_err_t r = lg_flow_open(txn, adapter, INT64_MAX, &fi);
	if(r)
		return r == LG_E_NOT_FOUND ? 0 : -1;
	while((f = lg_flow_next(fi))){
		(*n)++;
		*limit = f->limit;
	}
	lg_flow_close(fi);
	return 0;
}

#define STEP(x) do{ if(!(x)){ if(verbose) fprintf(stderr, "step failed line %d\n", __LINE__); goto fail; } }while(0)

/* returns 0 if everything committed, CLEAN_FAIL if a step reported failure (txn aborted) */
static int scenario(lg_graph_t g){
	lg_node_t *y = NULL, *z = NULL;
	lg_edge_t *e = NULL;
	lg_prop_t *p = NULL;
	lg_flow_cfg_t fa = { .query = "n(a)" }, fb = { .query = "n(b)" };
	lg_graph_txn_t txn = t_begin(g, NULL, 0);
	if(!txn) return CLEAN_FAIL;

	STEP(y = t_node_resolve(txn, "t", 1, "Y", 1));
	STEP(z = t_node_resolve(txn, "t", 1, "Z", 1));
	STEP(e = t_edge_resolve(txn, y, z, "e", 1, "E", 1));
	STEP(p = lg_graph_node_set(txn, y, "k", 1, "\"v\"", 3));
	STEP(0 == lg_graph_roles_set(txn, "{\"u\":[\"r\"]}", 11)); /* a reserved graph property through the internal setter */
	STEP(!lg_flow_set(txn, "d", &fa));
	STEP(!lg_flow_set(txn, "f", &fb));
	lg_mem_free(y); lg_mem_free(z); lg_mem_free(e); lg_mem_free(p);
	return lg_graph_txn_commit(txn) ? CLEAN_FAIL : 0;
fail:
	lg_mem_free(y); lg_mem_free(z); lg_mem_free(e); lg_mem_free(p);
	lg_graph_txn_abort(txn);
	return CLEAN_FAIL;
}

/* what a fresh read-only reopen sees: 0 = baseline only, 1 = everything, -1 = partial or broken */
static int observe(const char *path){
	int state = -1;
	lg_graph_t g = t_open(NULL, path, LG_RDONLY, NULL);
	if(!g) return -1;
	lg_graph_txn_t txn = t_begin(g, NULL, DB_RDONLY);
	if(!txn){ lg_graph_close(g); return -1; }

	lg_node_t *x = t_node_lookup(txn, "t", 1, "X", 1, 0);
	lg_node_t *y = t_node_lookup(txn, "t", 1, "Y", 1, 0);
	lg_node_t *z = t_node_lookup(txn, "t", 1, "Z", 1, 0);
	size_t nodes = lg_graph_nodes_count(txn, 0), edges = lg_graph_edges_count(txn, 0);
	int dn, fn;
	uint32_t lim;
	int have_d = !flows_of(txn, "d", &dn, &lim) && dn == 1;
	int have_f = !flows_of(txn, "f", &fn, &lim) && fn == 1;
	int no_flows = !flows_of(txn, "d", &dn, &lim) && dn == 0 && !flows_of(txn, "f", &fn, &lim) && fn == 0;
	lg_prop_t *p = y ? lg_graph_node_get(txn, y, "k", 1, 0) : NULL;
	lg_prop_t *rp = lg_graph_get(txn, "$roles", 6, 0);

	if(x && !y && !z && nodes == 1 + extra_nodes && edges == 0 && no_flows && !rp)
		state = 0;
	else if(x && y && z && nodes == 3 + extra_nodes && edges == 1 && p && have_d && have_f && rp)
		state = 1;

	lg_mem_free(rp);
	lg_mem_free(x); lg_mem_free(y); lg_mem_free(z); lg_mem_free(p);
	lg_graph_txn_abort(txn);
	lg_graph_close(g);
	return state;
}

/* scenario 2: reads, updates and deletes on top of scenario 1's committed result */

static int prepare2(const char *path){
	if(baseline(path))
		return -1;
	lg_graph_t g = t_open(NULL, path, 0, NULL);
	if(!g)
		return -1;
	int r = scenario(g);
	lg_graph_close(g);
	return r;
}

static int drain(lg_graph_iter_t it, int *n){
	lg_entry_t *e;
	if(!it)
		return 0;
	while((e = lg_graph_iter_next(it))){
		lg_mem_free(e);
		(*n)++;
	}
	lg_graph_iter_close(it);
	return 1;
}

static int scenario2(lg_graph_t g){
	lg_node_t *y = NULL, *z = NULL;
	lg_prop_t *p = NULL;
	lg_flow_cfg_t lim = { .set = LG_FLOW_SET_LIMIT, .limit = 7 }, fb2 = { .query = "n(d)" }, fq = { .query = "n(c)" };
	int n = 0, fn;
	uint32_t flim;
	lg_graph_txn_t txn = t_begin(g, NULL, 0);
	if(!txn) return CLEAN_FAIL;

	/* reads: a failure has to surface as a recorded txn error, never as a silently short result */
	STEP(lg_graph_nodes_count(txn, 0) == 3 && !lg_graph_txn_error(txn));
	STEP(lg_graph_edges_count(txn, 0) == 1 && !lg_graph_txn_error(txn));
	STEP(drain(lg_graph_nodes(txn, 0), &n) && !lg_graph_txn_error(txn) && n == 3);
	STEP(y = t_node_lookup(txn, "t", 1, "Y", 1, 0));
	STEP(z = t_node_lookup(txn, "t", 1, "Z", 1, 0));
	n = 0;
	STEP(drain(lg_graph_node_edges(txn, y, 0), &n) && !lg_graph_txn_error(txn) && n == 1);
	STEP(!flows_of(txn, "d", &fn, &flim) && fn == 1 && !lg_graph_txn_error(txn));
	STEP(!flows_of(txn, "f", &fn, &flim) && fn == 1 && !lg_graph_txn_error(txn));

	/* writes */
	STEP(p = lg_graph_node_set(txn, z, "p", 1, "1", 1));
	lg_mem_free(p);
	STEP(p = lg_graph_node_set(txn, y, "k", 1, "\"w\"", 3));
	lg_mem_free(p); p = NULL;
	lg_graph_node_unset(txn, y, "k", 1);
	STEP(!lg_graph_txn_error(txn));
	STEP(!lg_flow_set(txn, "d", &lim));
	STEP(!lg_flow_set(txn, "f", &fb2));
	STEP(!lg_flow_set(txn, "q", &fq));
	STEP(lg_graph_delete(txn, (lg_entry_t *)y));	/* cascades to edge E and y's props */
	STEP(!lg_graph_txn_error(txn));
	lg_mem_free(y); lg_mem_free(z);
	return lg_graph_txn_commit(txn) ? CLEAN_FAIL : 0;
fail:
	lg_mem_free(y); lg_mem_free(z); lg_mem_free(p);
	lg_graph_txn_abort(txn);
	return CLEAN_FAIL;
}

/* 0 = scenario 1's committed state, 1 = scenario 2 applied, -1 = anything else */
static int observe2(const char *path){
	if(1 == observe(path))
		return 0;
	int state = -1;
	lg_graph_t g = t_open(NULL, path, LG_RDONLY, NULL);
	if(!g) return -1;
	lg_graph_txn_t txn = t_begin(g, NULL, DB_RDONLY);
	if(!txn){ lg_graph_close(g); return -1; }

	lg_node_t *x = t_node_lookup(txn, "t", 1, "X", 1, 0);
	lg_node_t *y = t_node_lookup(txn, "t", 1, "Y", 1, 0);
	lg_node_t *z = t_node_lookup(txn, "t", 1, "Z", 1, 0);
	int dn, fn, qn;
	uint32_t dl, fl, ql;
	int d_ok = !flows_of(txn, "d", &dn, &dl) && dn == 1 && dl == 7;
	int f_ok = !flows_of(txn, "f", &fn, &fl) && fn == 2;
	int q_ok = !flows_of(txn, "q", &qn, &ql) && qn == 1;
	lg_prop_t *p = z ? lg_graph_node_get(txn, z, "p", 1, 0) : NULL;

	if(x && !y && z && d_ok && f_ok && q_ok && p &&
	   lg_graph_nodes_count(txn, 0) == 2 && lg_graph_edges_count(txn, 0) == 0)
		state = 1;

	lg_mem_free(x); lg_mem_free(y); lg_mem_free(z); lg_mem_free(p);
	lg_graph_txn_abort(txn);
	lg_graph_close(g);
	return state;
}

/* scenario 3: property splices on top of a committed whole value and one committed splice: two more splices (the second
 * replaces the first's materialized value), a splice on a node, a type change to a scalar, and an unset */

static char *doc_json(int variant){
	static char buf[1400];
	size_t n = 0;
	buf[n++] = '[';
	for(int i = 0; i < 40; i++)
		n += (size_t)snprintf(buf + n, sizeof buf - n, "%s\"element-%02d-%c\"", i ? "," : "", i, 'a' + (i == 7 ? variant : 0));
	buf[n++] = ']';
	buf[n] = 0;
	return buf;
}

static int prepare3(const char *path){
	lg_graph_t g = t_open(NULL, path, LG_OPEN_CREATE, NULL);
	if(!g) return -1;
	lg_graph_txn_t txn = t_begin(g, NULL, 0);
	if(!txn){ lg_graph_close(g); return -1; }
	lg_node_t *x = t_node_resolve(txn, "t", 1, "X", 1);
	int ok = x != NULL;
	for(int v = 0; ok && v < 2; v++){
		char *j = doc_json(v);
		lg_prop_t *a = lg_graph_set_json(txn, "doc", 3, j, strlen(j)), *b = lg_graph_node_set_json(txn, x, "doc", 3, j, strlen(j));
		ok = a && b;
		lg_mem_free(a); lg_mem_free(b);
	}
	if(ok){
		char *j = doc_json(0);
		lg_prop_t *a = lg_graph_set_json(txn, "two", 3, j, strlen(j)), *b = lg_graph_set_json(txn, "three", 5, "1", 1);
		ok = a && b;
		lg_mem_free(a); lg_mem_free(b);
	}
	lg_mem_free(x);
	if(ok){ /* the scenario is only worth running if the second write really is a splice */
		lg_prop_t *sp = lg_graph_get(txn, "doc", 3, 0);
		ok = sp && sp->val == LG_VAL_SPLICE;
		lg_mem_free(sp);
	}
	int r = ok ? lg_graph_txn_commit(txn) : (lg_graph_txn_abort(txn), LG_E_INTERNAL);
	lg_graph_close(g);
	return r;
}

static int scenario3(lg_graph_t g){
	lg_node_t *x = NULL;
	lg_prop_t *p = NULL;
	lg_graph_txn_t txn = t_begin(g, NULL, 0);
	if(!txn) return CLEAN_FAIL;
	STEP(x = t_node_lookup(txn, "t", 1, "X", 1, 0));
	for(int v = 2; v < 4; v++){
		char *j = doc_json(v);
		STEP(p = lg_graph_set_json(txn, "doc", 3, j, strlen(j)));
		lg_mem_free(p); p = NULL;
	}
	{
		char *j = doc_json(2);
		STEP(p = lg_graph_node_set_json(txn, x, "doc", 3, j, strlen(j)));
		lg_mem_free(p); p = NULL;
	}
	STEP(p = lg_graph_set_json(txn, "two", 3, "\"s\"", 3));
	lg_mem_free(p); p = NULL;
	lg_graph_unset(txn, "three", 5);
	STEP(!lg_graph_txn_error(txn));
	lg_mem_free(x);
	return lg_graph_txn_commit(txn) ? CLEAN_FAIL : 0;
fail:
	lg_mem_free(x); lg_mem_free(p);
	lg_graph_txn_abort(txn);
	return CLEAN_FAIL;
}

static int json_is(lg_graph_txn_t txn, lg_node_t *n, const char *key, lg_txnid_t asof, const char *want){
	lg_prop_t *p = n ? lg_graph_node_get(txn, n, (void *)key, strlen(key), asof) : lg_graph_get(txn, (void *)key, strlen(key), asof);
	if(!want){
		lg_mem_free(p);
		return !p;
	}
	if(!p) return 0;
	size_t len = 0;
	char *j = lg_graph_prop_json(txn, p, &len);
	int ok = j && len == strlen(want) && !memcmp(j, want, len);
	lg_mem_free(j); lg_mem_free(p);
	return ok;
}

/* 0 = prepared state, 1 = scenario applied, -1 = anything else */
static int observe3(const char *path){
	int state = -1;
	lg_graph_t g = t_open(NULL, path, LG_RDONLY, NULL);
	if(!g) return -1;
	lg_graph_txn_t txn = t_begin(g, NULL, DB_RDONLY);
	if(!txn){ lg_graph_close(g); return -1; }
	lg_node_t *x = t_node_lookup(txn, "t", 1, "X", 1, 0);
	char v0[1400], v1[1400], v2[1400], v3[1400];
	strcpy(v0, doc_json(0)); strcpy(v1, doc_json(1)); strcpy(v2, doc_json(2)); strcpy(v3, doc_json(3));
	if(x && json_is(txn, NULL, "doc", 0, v1) && json_is(txn, x, "doc", 0, v1) && json_is(txn, NULL, "two", 0, v0) &&
	   json_is(txn, NULL, "three", 0, "1"))
		state = 0;
	else if(x && json_is(txn, NULL, "doc", 0, v3) && json_is(txn, x, "doc", 0, v2) && json_is(txn, NULL, "two", 0, "\"s\"") &&
	        json_is(txn, NULL, "three", 0, NULL)){
		/* history survives: as of the scenario's txn, before its writes, the document was the prepared one */
		int first = 0;
		lg_prop_t *p = lg_graph_get(txn, "doc", 3, 0);
		if(p){
			first = json_is(txn, NULL, "doc", lg_graph_log_txnid(txn, p->id), v1);
			lg_mem_free(p);
		}
		if(first) state = 1;
	}
	lg_mem_free(x);
	lg_graph_txn_abort(txn);
	lg_graph_close(g);
	return state;
}

/* scenario 4: what a job restore does with splice records, in a restore transaction: two splice records applied exactly as given
 * on top of a committed whole value, and a whole-value record for a value the writer would have spliced */

static int doc_bytes(int variant, uint8_t **b, size_t *n){
	char *j = doc_json(variant);
	return lg_value_encode(NULL, j, strlen(j), b, n);
}

static lg_prop_t *restore_splice(lg_graph_txn_t txn, lg_logid_t parent, int from, int to){
	uint8_t *a, *b, *regs = NULL;
	size_t an, bn, ne;
	lg_splice_edit_t e[64];
	lg_prop_t *p = NULL;
	if(doc_bytes(from, &a, &an) || doc_bytes(to, &b, &bn)) return NULL;
	if(!lg_splice_diff(a, an - 1, b, bn - 1, e, 64, &ne) && ne && (regs = malloc(lg_splice_size(e, ne)))){ /* the regions the writer would find */
		const char *why = NULL;
		p = lg_graph_prop_restore_splice(txn, 0, "doc", 3, parent, regs, lg_splice_put(regs, e, ne, b), &why);
	}
	free(regs);
	lg_mem_free(a); lg_mem_free(b);
	return p;
}

static int prepare4(const char *path){
	lg_graph_t g = t_open(NULL, path, LG_OPEN_CREATE, NULL);
	if(!g) return -1;
	lg_graph_txn_t txn = t_begin(g, NULL, 0);
	if(!txn){ lg_graph_close(g); return -1; }
	char *j = doc_json(0);
	lg_prop_t *a = lg_graph_set_json(txn, "doc", 3, j, strlen(j)), *b = lg_graph_set_json(txn, "other", 5, j, strlen(j));
	int ok = a && b;
	lg_mem_free(a); lg_mem_free(b);
	int r = ok ? lg_graph_txn_commit(txn) : (lg_graph_txn_abort(txn), LG_E_INTERNAL);
	lg_graph_close(g);
	return r;
}

static int scenario4(lg_graph_t g){
	lg_prop_t *p = NULL, *q = NULL;
	lg_graph_txn_t txn = t_begin(g, NULL, LG_GRAPH_TXN_RESTORE);
	if(!txn) return CLEAN_FAIL;
	STEP(p = lg_graph_get(txn, "doc", 3, 0));
	STEP(q = restore_splice(txn, p->id, 0, 1));
	STEP(!lg_graph_txn_split(txn)); /* a restore commits one txn per element: each splice is a txn of its own */
	lg_mem_free(p);
	p = q; q = NULL;
	STEP(q = restore_splice(txn, p->id, 1, 2));
	STEP(!lg_graph_txn_split(txn));
	lg_mem_free(p); lg_mem_free(q);
	p = q = NULL;
	{
		char *j = doc_json(1);
		STEP(p = lg_graph_set_json(txn, "other", 5, j, strlen(j)));
		lg_mem_free(p); p = NULL;
	}
	STEP(!lg_graph_txn_error(txn));
	return lg_graph_txn_commit(txn) ? CLEAN_FAIL : 0;
fail:
	lg_mem_free(p); lg_mem_free(q);
	lg_graph_txn_abort(txn);
	return CLEAN_FAIL;
}

static int observe4(const char *path){
	int state = -1;
	lg_graph_t g = t_open(NULL, path, LG_RDONLY, NULL);
	if(!g) return -1;
	lg_graph_txn_t txn = t_begin(g, NULL, DB_RDONLY);
	if(!txn){ lg_graph_close(g); return -1; }
	char v0[1400], v1[1400], v2[1400];
	strcpy(v0, doc_json(0)); strcpy(v1, doc_json(1)); strcpy(v2, doc_json(2));
	lg_prop_t *d = lg_graph_get(txn, "doc", 3, 0), *o = lg_graph_get(txn, "other", 5, 0);
	if(d && o && json_is(txn, NULL, "doc", 0, v0) && json_is(txn, NULL, "other", 0, v0) && d->val != LG_VAL_SPLICE)
		state = 0;
	else if(d && o && d->val == LG_VAL_SPLICE && o->val != LG_VAL_SPLICE && json_is(txn, NULL, "doc", 0, v2) &&
	        json_is(txn, NULL, "other", 0, v1) && json_is(txn, NULL, "doc", lg_graph_log_txnid(txn, d->id), v1) &&
	        json_is(txn, NULL, "doc", lg_graph_log_txnid(txn, d->id) - 1, v0))
		state = 1;
	lg_mem_free(d); lg_mem_free(o);
	lg_graph_txn_abort(txn);
	lg_graph_close(g);
	return state;
}

/* ---- driver ---- */

static const struct { int err; const char *name; } ERRS[] = {
	{ ENOMEM, "ENOMEM" }, { EIO, "EIO" }, { MDB_MAP_FULL, "MAP_FULL" }, { MDB_TXN_FULL, "TXN_FULL" },
};

struct tally { int clean, done, crash, bad; };

static void first_line_matching(const char *file, const char *needle, char *out, size_t n){
	out[0] = 0;
	FILE *f = fopen(file, "r");
	if(!f) return;
	char line[512];
	while(fgets(line, sizeof line, f)){
		if(strstr(line, needle)){
			line[strcspn(line, "\n")] = 0;
			snprintf(out, n, "%s", line);
			break;
		}
	}
	fclose(f);
}

/* scenario 5: identity over a custom schema (string, nullable number, nullable boolean; edges likewise with three fields):
 * the txn adds nodes whose number fields are spelled differently and an edge, all through the canonical field forms */
static const char CUSTOM_KEYS[] =
	"{\"nodes\":[{\"name\":\"name\",\"type\":\"string\"},{\"name\":\"ver\",\"type\":\"number\",\"nullable\":true},{\"name\":\"ok\",\"type\":\"boolean\",\"nullable\":true}],"
	"\"edges\":[{\"name\":\"kind\",\"type\":\"string\",\"nullable\":false},{\"name\":\"w\",\"type\":\"number\"},{\"name\":\"flag\",\"type\":\"boolean\"}]}";

static lg_keyval_t kstr(uint8_t *b, const char *t){ size_t n = strlen(t); b[0] = JSB_STR; memcpy(b + 1, t, n); b[n + 1] = JSB_DOC_END; return (lg_keyval_t){ b, n + 2 }; }
static lg_keyval_t knum(uint8_t *b, const char *t){ size_t n = strlen(t); b[0] = JSB_NUM; memcpy(b + 1, t, n); b[n + 1] = JSB_DOC_END; return (lg_keyval_t){ b, n + 2 }; }
static lg_keyval_t kbool(uint8_t *b, int t){ b[0] = t ? JSB_TRUE : JSB_FALSE; b[1] = JSB_DOC_END; return (lg_keyval_t){ b, 2 }; }

static int prepare5(const char *path){
	uint8_t *d;
	size_t dn;
	lg_jbuf_t c = { 0 };
	char why[100];
	if(lg_value_encode(NULL, CUSTOM_KEYS, strlen(CUSTOM_KEYS), &d, &dn)) return -1;
	int r = lg_keys_parse(d, dn - 1, &c, why, sizeof why);
	lg_mem_free(d);
	if(r) return -1;
	lg_graph_opts_t o = { .keys = c.p, .keys_len = c.n };
	lg_graph_t g = t_open(NULL, path, LG_OPEN_CREATE, &o);
	free(c.p);
	if(!g) return -1;
	lg_graph_txn_t txn = t_begin(g, NULL, 0);
	if(!txn) return -1;
	uint8_t b[3][64];
	lg_keyval_t k[3] = { kstr(b[0], "X"), knum(b[1], "1"), kbool(b[2], 1) };
	lg_node_t *x = lg_graph_node_resolve(txn, k, 3);
	if(!x) return -1;
	lg_mem_free(x);
	r = lg_graph_txn_commit(txn);
	lg_graph_close(g);
	return r;
}

static int scenario5(lg_graph_t g){
	lg_node_t *y = NULL, *y2 = NULL, *z = NULL;
	lg_edge_t *e = NULL;
	lg_graph_txn_t txn = t_begin(g, NULL, 0);
	if(!txn) return CLEAN_FAIL;
	uint8_t b[3][64], c[3][64], d[3][64];
	lg_keyval_t ky[3] = { kstr(b[0], "Y"), knum(b[1], "2"), kbool(b[2], 0) };
	lg_keyval_t ky2[3] = { kstr(c[0], "Y"), knum(c[1], "2.00e0"), kbool(c[2], 0) };
	lg_keyval_t kz[3] = { kstr(d[0], "Z"), { NULL, 0 }, { NULL, 0 } };
	STEP(y = lg_graph_node_resolve(txn, ky, 3));
	STEP(y2 = lg_graph_node_resolve(txn, ky2, 3));
	STEP(y2->id == y->id);
	STEP(z = lg_graph_node_resolve(txn, kz, 3));
	lg_keyval_t ke[3] = { kstr(d[1], "E"), knum(d[2], "7"), { NULL, 0 } };
	STEP(e = lg_graph_edge_resolve(txn, y, z, ke, 3));
	STEP(0 == lg_graph_roles_set(txn, "{\"u\":[\"r\"]}", 11));
	lg_mem_free(y); lg_mem_free(y2); lg_mem_free(z); lg_mem_free(e);
	return lg_graph_txn_commit(txn) ? CLEAN_FAIL : 0;
fail:
	lg_mem_free(y); lg_mem_free(y2); lg_mem_free(z); lg_mem_free(e);
	lg_graph_txn_abort(txn);
	return CLEAN_FAIL;
}

static int observe5(const char *path){
	int state = -1;
	lg_graph_t g = t_open(NULL, path, LG_RDONLY, NULL);
	if(!g) return -1;
	lg_graph_txn_t txn = t_begin(g, NULL, DB_RDONLY);
	if(!txn){ lg_graph_close(g); return -1; }
	uint8_t b[3][64], c[3][64];
	lg_keyval_t kx[3] = { kstr(b[0], "X"), knum(b[1], "1.0"), kbool(b[2], 1) };
	lg_keyval_t ky[3] = { kstr(c[0], "Y"), knum(c[1], "2"), kbool(c[2], 0) };
	lg_node_t *x = lg_graph_node_lookup(txn, kx, 3, 0), *y = lg_graph_node_lookup(txn, ky, 3, 0);
	size_t nodes = lg_graph_nodes_count(txn, 0), edges = lg_graph_edges_count(txn, 0);
	lg_prop_t *rp = lg_graph_get(txn, "$roles", 6, 0);
	if(x && !y && nodes == 1 && edges == 0 && !rp)
		state = 0;
	else if(x && y && nodes == 3 && edges == 1 && rp)
		state = 1;
	lg_mem_free(rp); lg_mem_free(x); lg_mem_free(y);
	lg_graph_txn_abort(txn);
	lg_graph_close(g);
	return state;
}

/* scenario 6: an import of a small export document (two nodes, one edge) on top of the baseline node */
#define IMP_HDR "{\"format\":\"lg-export\",\"version\":" LG_EXPORT_VERSION_STR ",\"keys\":{\"nodes\":[{\"name\":\"type\",\"type\":\"string\"},{\"name\":\"value\",\"type\":\"string\"}],\"edges\":[{\"name\":\"type\",\"type\":\"string\",\"nullable\":false},{\"name\":\"value\",\"type\":\"string\"}]},\"nodes\":2,\"edges\":1}"

static int scenario6(lg_graph_t g){
	static const char *const L[] = {
		IMP_HDR,
		"{\"t\":\"n\",\"i\":0,\"key\":{\"type\":\"t\",\"value\":\"Y\"},\"props\":{\"p\":1}}",
		"{\"t\":\"n\",\"i\":1,\"key\":{\"type\":\"t\",\"value\":\"Z\"},\"props\":{}}",
		"{\"t\":\"e\",\"i\":0,\"src\":0,\"tgt\":1,\"key\":{\"type\":\"e\",\"value\":\"1\"},\"props\":{}}",
		"{\"t\":\"end\",\"nodes\":2,\"edges\":1}" };
	uint8_t *doc = malloc(1); // one array: the records without their terminators, then the close
	size_t dn = 1;
	if(!doc) return CLEAN_FAIL;
	doc[0] = 0xf6;
	for(size_t i = 0; i < sizeof L / sizeof *L; i++){
		uint8_t *p;
		size_t n;
		if(lg_value_encode(NULL, L[i], strlen(L[i]), &p, &n)){ free(doc); return CLEAN_FAIL; }
		uint8_t *q = realloc(doc, dn + n + 1);
		if(!q){ lg_mem_free(p); free(doc); return CLEAN_FAIL; }
		doc = q;
		memcpy(doc + dn, p, n - 1);
		dn += n - 1;
		lg_mem_free(p);
	}
	doc[dn++] = 0xfe;
	doc[dn++] = 0xff;
	uint64_t nn, ne;
	int r = lg_import(g, doc, dn, NULL, &nn, &ne);
	free(doc);
	return r || nn != 2 || ne != 1 ? CLEAN_FAIL : 0;
}

static int observe6(const char *path){
	int state = -1;
	lg_graph_t g = t_open(NULL, path, LG_RDONLY, NULL);
	if(!g) return -1;
	lg_graph_txn_t txn = t_begin(g, NULL, DB_RDONLY);
	if(!txn){ lg_graph_close(g); return -1; }
	size_t nodes = lg_graph_nodes_count(txn, 0), edges = lg_graph_edges_count(txn, 0);
	if(nodes == 1 + extra_nodes && edges == 0) state = 0;
	else if(nodes == 3 + extra_nodes && edges == 1) state = 1;
	lg_graph_txn_abort(txn);
	lg_graph_close(g);
	return state;
}

struct scen {
	const char *name;
	int (*prepare)(const char *path);
	int (*run)(lg_graph_t g);
	int (*observe)(const char *path);
	int multi; /* a second process commits COMPANION_TXNS write txns to the same file while the injected one runs */
	int snap;  /* 1: observe compares full snapshots (the expected ones come from the dry run) and the in-process redo pass runs too;
	            * 2: the same, but a known product failure: runs only when named with -s, and is not in the Makefile lanes */
};

#include "faultdel.h"

static const struct scen SCENS[] = {
	{ "write",  baseline, scenario,  observe, 0, 0 },
	{ "mutate", prepare2, scenario2, observe2, 0, 0 },
	{ "splice", prepare3, scenario3, observe3, 0, 0 },
	{ "restore", prepare4, scenario4, observe4, 0, 0 },
	{ "custom", prepare5, scenario5, observe5, 0, 0 },
	{ "import", baseline, scenario6, observe6, 0, 0 },
	{ "multi-write", baseline, scenario, observe, 1, 0 },
	{ "multi-import", baseline, scenario6, observe6, 1, 0 },
	{ "del-node", dprep, run_node, snap_observe, 0, 1 },
	{ "del-edge", dprep, run_edge, snap_observe, 0, 1 },
	{ "del-mixed", dprep, run_mixed, snap_observe, 0, 1 },
	/* fails today: core/lg.c _log_live treats an unreadable record as live, so a faulted repeated delete takes effect; wire it into the
	 * Makefile lanes (FAULT_SCN) and make it snap 1 once that is fixed */
	{ "del-twice", dprep, run_twice, snap_observe, 0, 2 },
	{ "del-recreate", dprep, run_recreate, snap_observe, 0, 1 },
	{ "del-new", dprep, run_new, snap_observe, 0, 1 },
	{ "del-splice", dprep, run_splice, snap_observe, 0, 1 },
	{ "del-child", dprep, run_child, snap_observe, 0, 1 },
	{ "del-child-undo", dprep, run_child_undo, snap_observe, 0, 1 },
};

#define COMPANION_TXNS 6

/* the uninjected writer: says it has the file open, then commits small txns that must all succeed whatever happens to
 * the other process's transaction (a failed writer must neither wedge nor damage the file) */
static int companion(const char *path, int ready_fd){
	lg_graph_t g = t_open(NULL, path, 0, NULL);
	if(!g) return 90;
	if(1 != write(ready_fd, "r", 1)) return 91;
	for(int i = 0; i < COMPANION_TXNS; i++){
		char v[8];
		int n = snprintf(v, sizeof v, "C%d", i);
		lg_graph_txn_t txn = t_begin(g, NULL, 0);
		if(!txn) return 92;
		lg_node_t *c = t_node_resolve(txn, "t", 1, v, (size_t)n);
		if(!c){ lg_graph_txn_abort(txn); return 93; }
		lg_mem_free(c);
		if(lg_graph_txn_commit(txn)) return 94;
	}
	lg_graph_close(g);
	return 0;
}

static int run_trial(const struct scen *sc, const char *dir, unsigned long n, int err, char *what, size_t whatlen){
	char path[512], log[512];
	snprintf(path, sizeof path, "%s/g.db", dir);
	snprintf(log, sizeof log, "%s/child.log", dir);
	if(sc->prepare(path)){ snprintf(what, whatlen, "prepare failed"); return 2; }

	int ready[2] = { -1, -1 };
	pid_t cpid = 0;
	extra_nodes = 0;
	if(sc->multi){
		if(pipe(ready)){ perror("pipe"); exit(2); }
		cpid = fork();
		if(cpid < 0){ perror("fork"); exit(2); }
		if(0 == cpid){
			close(ready[0]);
			_exit(companion(path, ready[1]));
		}
		close(ready[1]);
	}
	pid_t pid = fork();
	if(pid < 0){ perror("fork"); exit(2); }
	if(0 == pid){
		struct rlimit nocore = { 0, 0 }; /* a crash is recorded from the signal; a core file adds nothing */
		setrlimit(RLIMIT_CORE, &nocore);
		if(!freopen(log, "w", stderr)) _exit(98);
		setvbuf(stderr, NULL, _IONBF, 0);
		lg_graph_t g = NULL;
		lg_err_t open_err = lg_graph_open(NULL, path, 0, NULL, &g);
		if(open_err || !g){
			int saved_errno = errno;
			fprintf(stderr, "LG_FI pre-arm open failed: %s (%d), errno after open %d (%s)\n",
			        lg_err_name(open_err), (int)open_err, saved_errno, strerror(saved_errno));
			_exit(99);
		}
		char go;
		if(sc->multi && 1 != read(ready[0], &go, 1)) _exit(97); /* the companion has the file open: both writers now overlap */
		db_fi_arm(n, err);
		int r = sc->run(g);
		db_fi_disarm();
		lg_graph_close(g);
		_exit(r);
	}
	int status;
	waitpid(pid, &status, 0);
	if(sc->multi){
		int cst;
		close(ready[0]);
		waitpid(cpid, &cst, 0);
		if(!WIFEXITED(cst) || WEXITSTATUS(cst)){ snprintf(what, whatlen, "companion writer failed (status %d)", cst); return 2; }
		extra_nodes = COMPANION_TXNS;
	}

	char fired[512], assertion[512];
	first_line_matching(log, "LG_FI fired", fired, sizeof fired);
	first_line_matching(log, "ssertion", assertion, sizeof assertion);

	if(WIFSIGNALED(status)){
		snprintf(what, whatlen, "signal %d after [%.200s] %.200s", WTERMSIG(status), fired[0] ? fired + 12 : "no fault fired", assertion);
		return 1;
	}
	int code = WEXITSTATUS(status);
	int seen = sc->observe(path);
	if(0 == code && 1 == seen){ snprintf(what, whatlen, "%s", fired[0] ? fired + 12 : "none fired"); return 0; }
	if(CLEAN_FAIL == code && 0 == seen) return 3;
	if(code == 99){
		char opened[512];
		first_line_matching(log, "LG_FI pre-arm open failed", opened, sizeof opened);
		snprintf(what, whatlen, "exit 99, reopen state %d, fault: none fired; %s", seen,
		         opened[0] ? opened : "open failure not logged");
		return 2;
	}
	snprintf(what, whatlen, "exit %d, reopen state %d, fault: %s", code, seen, fired[0] ? fired + 12 : "none fired");
	return 2;
}

/* LG_TEST_TMP picks the filesystem under test */
static void new_dir(char *out, size_t n){
	snprintf(out, n, "%s/lg-fault-XXXXXX", getenv("LG_TEST_TMP") ? getenv("LG_TEST_TMP") : "/tmp");
	t_tmpdir(out);
}

static unsigned long count_points(const struct scen *sc){
	char dir[256], path[512];
	extra_nodes = 0; /* the dry run has no companion; a previous scenario's trials left it set */
	new_dir(dir, sizeof dir);
	snprintf(path, sizeof path, "%s/g.db", dir);
	if(sc->prepare(path)) exit(2);
	lg_graph_t g = t_open(NULL, path, 0, NULL);
	if(!g) exit(2);
	if(sc->snap) snap_expect(0, path);
	db_fi_arm(0, 0);
	if(sc->run(g)){ fprintf(stderr, "scenario fails without injection\n"); exit(2); }
	unsigned long n = db_fi_count();
	db_fi_disarm();
	lg_graph_close(g);
	if(sc->snap) snap_expect(1, path);
	if(1 != sc->observe(path)){ fprintf(stderr, "scenario result not seen after reopen\n"); exit(2); }
	t_rmtree(dir);
	return n;
}

static const char *only; /* -s NAME: run one scenario, so `make -j` can run them in separate processes */
/* -k N: run one trial in N (the sanitizer lane, where a trial costs most). Trial (point n, error k) runs when n + k + mode is
 * a multiple of N, mode 0 for the plain trials and 1 for the redo ones: every point still meets N-th of the errors and every
 * error N-th of the points, and with N = 2 a scenario with redo trials runs each (point, error) pair once, in one mode. */
/* Retain only failed trials when asked; LG_FAULT_KEEP still retains every trial. */
static void finish_trial(const char *dir, int bad){
	if(bad && getenv("LG_FAULT_KEEP_BAD")){
		printf("  LG_FAULT_KEEP_BAD: %s\n", dir);
		return;
	}
	if(!getenv("LG_FAULT_KEEP"))
		t_rmtree(dir);
}

static unsigned long sample = 1;
static int sampled(unsigned long n, size_t k, int mode){
	return 0 == (n + k + (unsigned long)mode) % sample;
}

int main(int argc, char **argv){
	alarm(3600); /* a writer lock left held by a failed process would otherwise hang the run */
	for(int i = 1; i < argc; i++)
		if(!strcmp(argv[i], "-v")) verbose = 1;
		else if(!strcmp(argv[i], "-s") && i + 1 < argc) only = argv[++i];
		else if(!strcmp(argv[i], "-k") && i + 1 < argc && (sample = strtoul(argv[++i], NULL, 10)) > 0) continue;
		else{ fprintf(stderr, "usage: fault [-v] [-s SCENARIO] [-k N]\n"); return 2; }

	int fail = 0, ran = 0;
	for(size_t si = 0; si < sizeof SCENS / sizeof *SCENS; si++){
		const struct scen *sc = &SCENS[si];
		if(only ? strcmp(only, sc->name) : 2 == sc->snap)
			continue;
		ran++;
		unsigned long points = count_points(sc);
		printf("scenario %s: %lu injectable calls, one trial in %lu\n", sc->name, points, sample);
		if(!points){
			printf("  [%s] no injectable calls: the scenario never reached the storage layer\n", sc->name);
			fail = 1;
			continue;
		}
		for(size_t k = 0; k < sizeof ERRS / sizeof *ERRS; k++){
			struct tally t = { 0, 0, 0, 0 };
			for(unsigned long n = 1; n <= points; n++){
				if(!sampled(n, k, 0))
					continue;
				char dir[256], what[1024] = "";
				new_dir(dir, sizeof dir);
				int v = run_trial(sc, dir, n, ERRS[k].err, what, sizeof what);
				switch(v){
					case 0: t.done++; if(verbose) printf("  [%s %s #%lu] done despite fault: %s\n", sc->name, ERRS[k].name, n, what); break;
					case 3: t.clean++; break;
					case 1: t.crash++; fail = 1; printf("  [%s %s #%lu] CRASH %s\n", sc->name, ERRS[k].name, n, what); break;
					default: t.bad++; fail = 1; printf("  [%s %s #%lu] BAD %s\n", sc->name, ERRS[k].name, n, what); break;
				}
				finish_trial(dir, v == 1 || v == 2);
			}
			printf("  %-9s clean %3d  done %3d  crash %3d  bad %3d\n", ERRS[k].name, t.clean, t.done, t.crash, t.bad);
		}
		if(sc->snap){
			for(size_t k = 0; k < sizeof ERRS / sizeof *ERRS; k++){
				struct redo_tally t = { 0, 0, 0, 0 };
				for(unsigned long n = 1; n <= points; n++){
					if(!sampled(n, k, 1))
						continue;
					char dir[256], what[1024] = "";
					new_dir(dir, sizeof dir);
					int bad = !redo_trial(sc, dir, n, ERRS[k].err, &t, what, sizeof what);
					if(bad){
						t.bad++;
						fail = 1;
						printf("  [%s %s #%lu redo] BAD %s\n", sc->name, ERRS[k].name, n, what);
					}
					finish_trial(dir, bad);
				}
				printf("  %-9s redo: failed-then-redone %3d  survived %3d  (grown after AGAIN %3d)  bad %3d\n", ERRS[k].name, t.clean, t.done, t.again, t.bad);
				if(MDB_MAP_FULL == ERRS[k].err && !t.again){
					printf("  [%s] no injected map-full surfaced as LG_E_AGAIN\n", sc->name);
					fail = 1;
				}
			}
		}
	}
	if(!ran){
		fprintf(stderr, "no scenario named '%s'\n", only ? only : "");
		return 2;
	}
	puts(fail ? "FAIL" : "ok");
	return fail;
}
