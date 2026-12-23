#include <float.h>
#include <locale.h>
#include <math.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "derive.h"
#include "graph_int.h"
#include "graph_sys.h"
#include "jsb.h"
#include "valcmp.h"

typedef struct {
	lg_graph_txn_t txn;
	lg_err_t err;
} ctx_t;

#define KEYIS(k, n, lit) ((n) == sizeof(lit) - 1 && !memcmp((k), (lit), sizeof(lit) - 1))

static int is_depth(const char *k, size_t n){ return KEYIS(k, n, LG_GRAPH_SYS_DEPTH); }
static int is_cost(const char *k, size_t n){ return KEYIS(k, n, LG_GRAPH_SYS_COST); }

// parses a jsb number (text between the type byte and the terminator) whatever the process locale's decimal point is, and
// however long its spelling (0.000...01 is a number like any other); 0 for a non-number, or out of memory
static int to_double(const uint8_t *v, size_t n, double *out){
	char stack[64];
	if(!lg_value_is_number(v, n))
		return 0;
	char *buf = n - 1 <= sizeof stack ? stack : malloc(n - 1);
	if(!buf)
		return 0;
	int ok = 0;
	memcpy(buf, v + 1, n - 2);
	buf[n - 2] = 0;
	const char *dp = localeconv()->decimal_point;
	char *dot = strchr(buf, '.');
	if(dot && dp[0] && dp[1] == 0)
		*dot = dp[0];
	if(!dot || !dp[0] || !dp[1]){ // else a multi-byte decimal point: not worth supporting
		char *end;
		double d = strtod(buf, &end);
		if(!*end && d == d && d - d == 0){
			*out = d;
			ok = 1;
		}
	}
	if(buf != stack)
		free(buf);
	return ok;
}

// a depth plus a cost: in double precision (an integer past 2^53 rounds), and a sum of two finite numbers past the largest
// double is that double, so a node reached through it still gets a depth. No depth (infinity) stays none.
static double plus(double a, double b){
	const double s = a + b;
	return s > DBL_MAX && isfinite(a) && isfinite(b) ? DBL_MAX : s;
}

static size_t from_double(double d, uint8_t out[48]){
	char buf[40];
	if(d == 0)
		d = 0; // no negative zero
	if(d > -1e15 && d < 1e15 && (double)(int64_t)d == d)
		snprintf(buf, sizeof buf, "%lld", (long long)(int64_t)d);
	else{ // the shortest spelling that reads back as exactly d: 0.1 stays 0.1, 0.1 + 0.2 is 0.30000000000000004
		for(int prec = 15; prec <= 17; prec++){
			snprintf(buf, sizeof buf, "%.*g", prec, d);
			if(prec == 17 || strtod(buf, NULL) == d)
				break;
		}
	}
	const char *dp = localeconv()->decimal_point;
	char *p = strstr(buf, dp);
	if(p && dp[0] && !dp[1] && dp[0] != '.')
		*p = '.';
	size_t n = strlen(buf);
	out[0] = JSB_NUM;
	memcpy(out + 1, buf, n);
	out[n + 1] = JSB_DOC_END;
	return n + 2;
}

// errors are sticky in c->err; the helpers below return nothing and every loop tests c->err
static void fail(ctx_t *c, lg_err_t r){
	if(!c->err)
		c->err = r;
}

// a pointer-returning call came back NULL: why it says, else dflt
static void failp(ctx_t *c, lg_err_t dflt){
	lg_err_t e = lg_graph_txn_error(c->txn);
	if(!e)
		e = lg_graph_txn_last_error(c->txn);
	fail(c, e ? e : dflt);
}

static void set_value(ctx_t *c, lg_entry_t *owner, const char *key, const uint8_t *v, size_t vlen){
	lg_prop_t *p = lg_graph_sys_entity_set(c->txn, owner, (void *)key, strlen(key), (void *)v, vlen);
	if(!p){
		failp(c, LG_E_INTERNAL);
		return;
	}
	lg_mem_free(p);
}

// the property's value as a number: 1 if it is one; a failed read is recorded on c and gives 0
static int read_number(ctx_t *c, lg_prop_t *p, double *d){
	lg_pv_t pv;
	lg_err_t r = lg_graph_prop_value(c->txn, p, &pv);
	if(r || !pv.p){
		fail(c, r ? r : LG_E_CORRUPT);
		return 0;
	}
	int ok = to_double(pv.p, pv.n, d);
	lg_graph_pv_free(&pv);
	return ok;
}

// current numeric value of a node's depth, or +inf when absent or not a number
static void node_depth(ctx_t *c, lg_node_t *n, double *d){
	*d = INFINITY;
	lg_prop_t *p = lg_graph_node_get(c->txn, n, LG_GRAPH_SYS_DEPTH, sizeof LG_GRAPH_SYS_DEPTH - 1, 0);
	if(!p)
		return;
	double x;
	if(read_number(c, p, &x))
		*d = x;
	lg_mem_free(p);
}

static void lower_depth(ctx_t *c, lg_node_t *n, double cand){
	double cur;
	node_depth(c, n, &cur);
	if(c->err || !(cand < cur))
		return;
	uint8_t buf[48];
	size_t len = from_double(cand, buf);
	set_value(c, (lg_entry_t *)n, LG_GRAPH_SYS_DEPTH, buf, len);
}

static int edge_cost(ctx_t *c, lg_edge_t *e, double *cost){
	lg_prop_t *p = lg_graph_edge_get(c->txn, e, LG_GRAPH_SYS_COST, sizeof LG_GRAPH_SYS_COST - 1, 0);
	if(!p)
		return 0;
	double x;
	int ok = read_number(c, p, &x) && x >= 0;
	lg_mem_free(p);
	if(ok)
		*cost = x;
	return ok;
}

static void relax_from_node(ctx_t *c, lg_node_t *node, double depth){
	for(int out = 0; out < 2 && !c->err; out++){
		lg_graph_iter_t it = out ? lg_graph_node_edges_out(c->txn, node, 0) : lg_graph_node_edges_in(c->txn, node, 0);
		if(!it){
			failp(c, LG_E_INTERNAL);
			return;
		}
		lg_entry_t *e;
		while(!c->err && (e = lg_graph_iter_next(it))){
			double cost = 0;
			if(edge_cost(c, (lg_edge_t *)e, &cost)){
				lg_entry_t *other = lg_graph_entry(c->txn, out ? ((lg_edge_t *)e)->tgt : ((lg_edge_t *)e)->src);
				if(other){
					lower_depth(c, (lg_node_t *)other, plus(depth, cost));
					lg_mem_free(other);
				}else{
					failp(c, LG_E_CORRUPT);
				}
			}
			lg_mem_free(e);
		}
		lg_graph_iter_close(it);
	}
}

static void relax_edge(ctx_t *c, lg_edge_t *e, double cost){
	lg_entry_t *s = lg_graph_entry(c->txn, e->src), *t = lg_graph_entry(c->txn, e->tgt);
	if(s && t){
		double ds, dt;
		node_depth(c, (lg_node_t *)s, &ds);
		if(!c->err)
			node_depth(c, (lg_node_t *)t, &dt);
		if(!c->err){
			if(dt > plus(ds, cost))
				lower_depth(c, (lg_node_t *)t, plus(ds, cost));
			else if(ds > plus(dt, cost))
				lower_depth(c, (lg_node_t *)s, plus(dt, cost));
		}
	}else{
		failp(c, LG_E_CORRUPT);
	}
	lg_mem_free(s);
	lg_mem_free(t);
}

static void handle(ctx_t *c, lg_entry_t *e){
	if(e->next)
		return; // superseded or deleted since
	if(e->rectype != LG_GRAPH_PROP)
		return;
	lg_prop_t *p = (lg_prop_t *)e;
	if(!p->pid)
		return; // graph-level property
	size_t klen;
	const char *key = lg_graph_string(c->txn, p->key, &klen);
	if(!key){
		failp(c, LG_E_CORRUPT);
		return;
	}
	// classify now: the string points into the map and later writes may invalidate it
	const int depth = is_depth(key, klen), cost = is_cost(key, klen);
	if(!depth && !cost)
		return;
	lg_entry_t *parent = lg_graph_entry(c->txn, p->pid);
	if(!parent){
		failp(c, LG_E_CORRUPT);
		return;
	}
	if(!parent->next){
		double d;
		if(parent->rectype == LG_GRAPH_NODE && depth){
			if(read_number(c, p, &d))
				relax_from_node(c, (lg_node_t *)parent, d);
		}else if(parent->rectype == LG_GRAPH_EDGE && cost){
			if(read_number(c, p, &d) && d >= 0)
				relax_edge(c, (lg_edge_t *)parent, d);
		}
	}
	lg_mem_free(parent);
}

lg_err_t lg_derive(lg_graph_txn_t txn, lg_logid_t from){
	ctx_t c = { .txn = txn };
	for(lg_logid_t id = from; !c.err && id < lg_graph_log_next_id(txn); id++){
		lg_entry_t *e = lg_graph_entry(txn, id);
		if(!e){
			if(!lg_graph_txn_error(txn))
				fail(&c, LG_E_CORRUPT);
			break;
		}
		handle(&c, e);
		lg_mem_free(e);
	}
	return c.err ? c.err : lg_graph_txn_error(txn);
}
