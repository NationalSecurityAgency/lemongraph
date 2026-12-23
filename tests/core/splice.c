/*
 * Property splices: a container value is stored as one jsb blob per (owner, key); a write logs a byte splice against the
 * previous version or a whole value (also the checkpoint). Checked against a reference model that keeps every version.
 * - differential: random edits of objects and arrays (same-length, length-changing, member insert/delete), type changes,
 *   unsets, repeated values, aborted txns; as of every txn the value of every (owner, key) must equal the model's, for the
 *   graph level and a node, live, after commit and after reopening (readonly). Versions written and overwritten inside one
 *   txn cannot be named by a position, so every version is also rebuilt from its own record.
 * - checkpoints: a run of splices never exceeds SPLICE_CKPT_N; a long chain of tiny edits crosses the boundary twice.
 * - size: the graph-level set of 100k uuids (the design's worst case) against whole-value rewrites.
 * SPLICE_N sets the number of random operations (default 3000), SPLICE_SIZE_N the members of the size check (default 5000;
 * the 100k acceptance run sets 100000), SPLICE_GATES=<members> runs the timing gates of the design (not part of make check).
 */
#include <errno.h>
#include <fcntl.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

#include "jsb.h"
#include "lmdb.h"
#include "idhelp.h"
#include "lg.h"
#include "graph_int.h"
#include "splice.h"
#include "value.h"

#include "opnhelp.h"
#include "check.h"
#include "tmphelp.h"

/* Raw LMDB inspections must use the same mapping mode as lg on 32-bit. */
#if SIZE_MAX < UINT64_MAX
#define RAW_MDB_FLAGS (MDB_NOSUBDIR | MDB_REMAP_CHUNKS)
#else
#define RAW_MDB_FLAGS MDB_NOSUBDIR
#endif

static uint64_t rs = 0x9e3779b97f4a7c15ULL;
static uint64_t rnd(void){ rs ^= rs << 13; rs ^= rs >> 7; rs ^= rs << 17; return rs; }
static unsigned pick(unsigned n){ return (unsigned)(rnd() % n); }

/* ---- reference model: every version of every (owner, key) ---- */

typedef struct { uint64_t id; lg_txnid_t txn; uint8_t *b; size_t n; } ver; /* n == 0: unset; txn is cached once asked for */
typedef struct { ver *v; size_t nv, cap, ncommit; } hist;

#define NKEYS 4
#define NOWN 2
static const char *const KEYS[NKEYS] = { "ka", "kb", "kc", "kd" };
static hist H[NOWN][NKEYS];

static void h_add(hist *h, uint64_t id, const void *b, size_t n){
	if(h->nv == h->cap){
		h->cap = h->cap ? h->cap * 2 : 8;
		h->v = realloc(h->v, h->cap * sizeof *h->v);
		CHECK(h->v);
	}
	h->v[h->nv].id = id;
	h->v[h->nv].txn = 0;
	h->v[h->nv].n = n;
	h->v[h->nv].b = n ? memcpy(malloc(n), b, n) : NULL;
	h->nv++;
}

/* the version in force as of the txn asof (0 = now): the last one written by an earlier txn */
static const ver *h_at(lg_graph_txn_t t, hist *h, lg_txnid_t asof){
	const ver *r = NULL;
	for(size_t i = 0; i < h->nv; i++){
		ver *v = &h->v[i];
		if(!v->txn)
			v->txn = lg_graph_log_txnid(t, v->id);
		CHECK(v->txn);
		if(!asof || v->txn < asof)
			r = v;
	}
	return r;
}

/* ---- documents ---- */

#define MAXM 600
#define MLEN 40 /* room for one member */
typedef struct { char m[MAXM][MLEN]; int n; int kind; char scalar[64]; } doc; /* kind 0 object, 1 array, 2 scalar, 3 unset */
static doc D[NOWN][NKEYS];

static void member(doc *d, char *out, int i){
	static const char *const V[] = { "1", "22", "333", "true", "null", "\"a\"", "\"bcd\"", "12345678", "-7.5", "\"xxxxxxxxxxxx\"" };
	if(d->kind == 0)
		snprintf(out, MLEN, "\"k%05u\":%s", (unsigned)(rnd() % 100000 + i * 0), V[pick(10)]);
	else
		strcpy(out, V[pick(10)]);
}

static char *render(const doc *d){
	size_t cap = 64 + (size_t)d->n * 44;
	char *s = malloc(cap), *x = s;
	CHECK(s);
	if(d->kind == 2)
		return strcpy(s, d->scalar);
	*x++ = d->kind ? '[' : '{';
	for(int i = 0; i < d->n; i++){
		if(i)
			*x++ = ',';
		x += snprintf(x, cap - (size_t)(x - s), "%s", d->m[i]);
	}
	*x++ = d->kind ? ']' : '}';
	*x = 0;
	return s;
}

static void fill(doc *d, int kind, int n){
	d->kind = kind;
	d->n = n;
	for(int i = 0; i < n; i++)
		member(d, d->m[i], i);
}

static void mutate(doc *d){
	unsigned r = pick(100);
	if(d->kind >= 2 || r < 6){ /* type change, including a small container that stays a whole value */
		static const char *const S[] = { "\"s\"", "42", "null", "\"a longer string value here\"" };
		switch(pick(4)){
		case 0: fill(d, pick(2), 1 + pick(MAXM - 20)); return;
		case 1: fill(d, pick(2), 1 + pick(6)); return;
		default: d->kind = 2; strcpy(d->scalar, S[pick(4)]); d->n = 0; return;
		}
	}
	if(!d->n){
		fill(d, d->kind, 5 + pick(100));
		return;
	}
	if(r < 55){ /* edit one member, usually keeping its length */
		int i = (int)pick((unsigned)d->n);
		if(d->kind == 0){
			char *c = strchr(d->m[i], ':');
			static const char *const V[] = { "1", "2", "3", "true", "null" };
			snprintf(c + 1, MLEN - (size_t)(c + 1 - d->m[i]), "%s", V[pick(5)]);
		}else{
			member(d, d->m[i], i);
		}
	}else if(r < 70){ /* edit one member, any length */
		int i = (int)pick((unsigned)d->n);
		member(d, d->m[i], i);
	}else if(r < 85){ /* insert */
		if(d->n < MAXM - 1){
			int i = (int)pick((unsigned)d->n + 1);
			memmove(d->m[i + 1], d->m[i], (size_t)(d->n - i) * sizeof d->m[0]);
			member(d, d->m[i], i);
			d->n++;
		}
	}else if(r < 95){ /* delete */
		int i = (int)pick((unsigned)d->n);
		memmove(d->m[i], d->m[i + 1], (size_t)(d->n - 1 - i) * sizeof d->m[0]);
		d->n--;
	}else{ /* a burst: touch several members, a region that is not small */
		for(int k = 0, c = 2 + (int)pick(40); k < c && d->n; k++){
			int i = (int)pick((unsigned)d->n);
			member(d, d->m[i], i);
		}
	}
}

/* ---- the graph under test ---- */

static lg_graph_txn_t T;
static lg_node_t *N0;

/* These tests probe splicing on arbitrary, unsorted values, so they store the encoded bytes through the raw setters
 * (the transactions opt out of the canonical-array check) instead of the normalizing *_set_json. */
static lg_prop_t *raw_set_json(lg_graph_txn_t t, lg_node_t *n, void *key, size_t klen, const char *json, size_t jl){
	uint8_t *b;
	size_t bn;
	CHECK(0 == lg_value_encode(NULL, json, jl, &b, &bn));
	lg_prop_t *p = n ? lg_graph_node_set(t, n, key, klen, b, bn) : lg_graph_set(t, key, klen, b, bn);
	lg_mem_free(b);
	return p;
}

static void put(int own, int k){
	doc *d = &D[own][k];
	hist *h = &H[own][k];
	uint64_t before = lg_graph_log_next_id(T);
	if(d->kind == 3){
		const ver *cur = h_at(T, h, 0);
		if(cur && cur->n){
			if(own)
				lg_graph_node_unset(T, N0, (void *)KEYS[k], 2);
			else
				lg_graph_unset(T, (void *)KEYS[k], 2);
			CHECK(0 == lg_graph_txn_error(T));
			CHECK(lg_graph_log_next_id(T) == before + 1);
			h_add(h, before, NULL, 0);
		}
		return;
	}
	char *json = render(d);
	uint8_t *b;
	size_t bn;
	CHECK(0 == lg_value_encode(NULL, json, strlen(json), &b, &bn));
	lg_prop_t *p = raw_set_json(T, own ? N0 : NULL, (void *)KEYS[k], 2, json, strlen(json));
	CHECK(p && 0 == lg_graph_txn_error(T));
	const ver *cur = h_at(T, h, 0);
	if(cur && cur->n == bn && !memcmp(cur->b, b, bn)){
		CHECK(lg_graph_log_next_id(T) == before && p->id == cur->id); /* an identical value writes nothing */
	}else{
		CHECK(lg_graph_log_next_id(T) == before + 1 && p->id == before);
		h_add(h, before, b, bn);
	}
	lg_mem_free(p);
	lg_mem_free(b);
	free(json);
}

static void check_one(lg_graph_txn_t t, lg_node_t *n, int own, int k, lg_txnid_t asof){
	lg_prop_t *p = own ? lg_graph_node_get(t, n, (void *)KEYS[k], 2, asof) : lg_graph_get(t, (void *)KEYS[k], 2, asof);
	const ver *w = h_at(t, &H[own][k], asof);
	if(!w || !w->n){
		if(p){
			fprintf(stderr, "own %d key %d asof %lu: want unset, got id %lu\n", own, k, (unsigned long)asof, (unsigned long)p->id);
			exit(1);
		}
		return;
	}
	if(!p){
		fprintf(stderr, "own %d key %d asof %lu: want id %lu, got unset\n", own, k, (unsigned long)asof, (unsigned long)w->id);
		exit(1);
	}
	CHECK(p->id == w->id);
	lg_pv_t pv;
	CHECK(0 == lg_graph_prop_value(t, p, &pv));
	if(pv.n != w->n || memcmp(pv.p, w->b, w->n)){
		fprintf(stderr, "own %d key %d asof %lu id %lu: value differs (%zu vs %zu bytes)\n", own, k, (unsigned long)asof,
		        (unsigned long)w->id, pv.n, w->n);
		exit(1);
	}
	lg_graph_pv_free(&pv);
	lg_mem_free(p);
}

/* every position from before the first txn to past the last (the open txn included, if t is writing), then now */
static void check_all(lg_graph_txn_t t, lg_node_t *n, uint64_t stride){
	lg_txnid_t next = lg_graph_txn_next_id(t);
	for(lg_txnid_t a = 1; a <= next + 1; a += (a + stride < next ? stride : 1))
		for(int o = 0; o < NOWN; o++)
			for(int k = 0; k < NKEYS; k++)
				check_one(t, n, o, k, a);
	for(int o = 0; o < NOWN; o++)
		for(int k = 0; k < NKEYS; k++)
			check_one(t, n, o, k, 0);
}

/* every stored version, mid-txn ones included, rebuilt from its own record (stride 1: all of them) */
static void check_versions(lg_graph_txn_t t, size_t stride){
	for(int o = 0; o < NOWN; o++)
		for(int k = 0; k < NKEYS; k++){
			const hist *h = &H[o][k];
			for(size_t i = 0; i < h->nv; i += i + stride < h->nv ? stride : 1){
				const ver *v = &h->v[i];
				if(!v->n)
					continue;
				lg_entry_t *e = lg_graph_entry(t, v->id);
				CHECK(e && e->rectype == LG_GRAPH_PROP);
				lg_pv_t pv;
				CHECK(0 == lg_graph_prop_value(t, (lg_prop_t *)e, &pv));
				CHECK(pv.n == v->n && !memcmp(pv.p, v->b, v->n));
				lg_graph_pv_free(&pv);
				lg_mem_free(e);
			}
		}
}

/* a run of splice versions between two whole values never exceeds the checkpoint interval; returns the longest seen */
#ifndef SPLICE_CKPT_N
#define SPLICE_CKPT_N 4096 /* the core's value; the sanitizer build overrides both */
#endif
static unsigned check_runs(lg_graph_txn_t t){
	unsigned longest = 0;
	for(int o = 0; o < NOWN; o++)
		for(int k = 0; k < NKEYS; k++){
			unsigned run = 0;
			for(size_t i = 0; i < H[o][k].nv; i++){
				const ver *v = &H[o][k].v[i];
				lg_entry_t *e = v->n ? lg_graph_entry(t, v->id) : NULL;
				if(e && e->rectype == LG_GRAPH_PROP && ((lg_prop_t *)e)->val == LG_VAL_SPLICE)
					run++;
				else
					run = 0;
				CHECK(run < SPLICE_CKPT_N);
				if(run > longest)
					longest = run;
				lg_mem_free(e);
			}
		}
	return longest;
}

static void commit_model(void){
	for(int o = 0; o < NOWN; o++)
		for(int k = 0; k < NKEYS; k++)
			H[o][k].ncommit = H[o][k].nv;
}

static void abort_model(void){
	for(int o = 0; o < NOWN; o++)
		for(int k = 0; k < NKEYS; k++){
			hist *h = &H[o][k];
			while(h->nv > h->ncommit)
				free(h->v[--h->nv].b);
		}
}

static lg_graph_t open_g(const char *path, int ro, lg_graph_txn_t *t){
	lg_graph_t g = t_open(NULL, path, ro ? LG_RDONLY : LG_OPEN_CREATE, NULL);
	CHECK(g);
	*t = t_begin(g, NULL, ro ? DB_RDONLY : LG_GRAPH_TXN_NONCANONICAL);
	CHECK(*t);
	return g;
}

static lg_node_t *node_in(lg_graph_txn_t t, const uint8_t *tv, size_t tn, const uint8_t *vv, size_t vn){
	return t_node_lookup(t, (void *)tv, tn, (void *)vv, vn, 0);
}

static void differential(const char *dir){
	char path[256];
	snprintf(path, sizeof path, "%s/d.db", dir);
	int nops = getenv("SPLICE_N") ? atoi(getenv("SPLICE_N")) : 3000;
	lg_graph_t g;
	uint8_t *tv, *vv;
	size_t tn, vn;
	CHECK(0 == lg_value_encode(NULL, "\"t\"", 3, &tv, &tn) && 0 == lg_value_encode(NULL, "\"v\"", 3, &vv, &vn));
	g = open_g(path, 0, &T);
	N0 = t_node_resolve(T, tv, tn, vv, vn);
	CHECK(N0);
	CHECK(0 == lg_graph_txn_commit(T));
	commit_model();
	for(int o = 0; o < NOWN; o++)
		for(int k = 0; k < NKEYS; k++)
			D[o][k].kind = 3;

	int done = 0, txns = 0;
	while(done < nops){
		T = t_begin(g, NULL, LG_GRAPH_TXN_NONCANONICAL);
		CHECK(T);
		int batch = 1 + (int)pick(40), doomed = pick(8) == 0;
		doc save[NOWN][NKEYS];
		memcpy(save, D, sizeof D);
		for(int i = 0; i < batch && done < nops; i++, done++){
			int o = (int)pick(NOWN), k = (int)pick(NKEYS);
			doc *d = &D[o][k];
			if(d->kind == 3)
				fill(d, pick(4) ? 0 : 1, pick(3) ? 20 + (int)pick(200) : (int)pick(8));
			else if(pick(25) == 0)
				d->kind = 3;
			else
				mutate(d);
			put(o, k);
			if(pick(10) == 0)
				put(o, k); /* the same value again */
		}
		if(doomed){
			lg_graph_txn_abort(T);
			abort_model();
			memcpy(D, save, sizeof D);
		}else{
			if(txns % 7 == 0){
				check_all(T, N0, 1 + lg_graph_txn_next_id(T) / 40); /* inside the writing txn */
				check_versions(T, 1 + lg_graph_log_next_id(T) / 400);
			}
			CHECK(0 == lg_graph_txn_commit(T));
			commit_model();
		}
		txns++;
		if(txns % 25 == 0){ /* reopen mid-way: the materialized values must come back from disk */
			lg_graph_close(g);
			g = open_g(path, 0, &T);
			lg_graph_txn_abort(T);
		}
	}
	lg_mem_free(N0);
	lg_graph_close(g);

	g = open_g(path, 1, &T);
	N0 = node_in(T, tv, tn, vv, vn);
	CHECK(N0);
	check_all(T, N0, 1);
	check_versions(T, 1);
	uint64_t next = lg_graph_log_next_id(T);
	unsigned longest = check_runs(T);
	size_t nver = 0, nsplice = 0;
	for(uint64_t id = 1; id < next; id++){
		lg_entry_t *e = lg_graph_entry(T, id);
		if(e && e->rectype == LG_GRAPH_PROP){
			nver++;
			nsplice += ((lg_prop_t *)e)->val == LG_VAL_SPLICE;
		}
		lg_mem_free(e);
	}
	CHECK(nsplice > nver / 10); /* the workload must exercise the splice path, not only whole values */
	printf("splice differential: %d ops, %zu property versions, %zu splices, longest run %u, next id %lu\n", done, nver, nsplice, longest,
	       (unsigned long)next);
	lg_mem_free(N0);
	lg_graph_txn_abort(T);
	lg_graph_close(g);
	lg_mem_free(tv);
	lg_mem_free(vv);
}

/* ---- checkpoint boundaries ---- */

/* Reading version i replays its run of splices, so checking every version of a 4096-long run is quadratic (half a minute). The real
 * build checks every 16th version plus both ends of every run, where a checkpoint goes wrong; the sanitizer build's short runs check all. */
#ifndef SPLICE_VERIFY_EVERY
#define SPLICE_VERIFY_EVERY (SPLICE_CKPT_N > 256 ? 16 : 1)
#endif

static int is_splice(lg_graph_txn_t t, uint64_t id){
	lg_entry_t *e = lg_graph_entry(t, id);
	CHECK(e && e->rectype == LG_GRAPH_PROP);
	int r = ((lg_prop_t *)e)->val == LG_VAL_SPLICE;
	lg_mem_free(e);
	return r;
}

static void chain(const char *dir, int members, int edits, int burst, const char *name){
	char path[256];
	snprintf(path, sizeof path, "%s/%s.db", dir, name);
	lg_graph_txn_t t;
	lg_graph_t g = open_g(path, 0, &t);
	size_t cap = (size_t)members * 14 + 16;
	char *json = malloc(cap);
	CHECK(json);
	char *digit[8192];
	size_t jl = 0;
	json[jl++] = '[';
	int nd = 0;
	for(int i = 0; i < members; i++){
		if(i)
			json[jl++] = ',';
		if(nd < 8192)
			digit[nd++] = json + jl + 2;
		jl += (size_t)snprintf(json + jl, cap - jl, "\"m%05d\"", i);
	}
	json[jl++] = ']';
	json[jl] = 0;
	uint64_t ids[8192];
	uint8_t *vals[8192];
	size_t lens[8192];
	int nv = 0;
	for(int e = 0; e <= edits; e++){
		if(e){ /* burst adjacent members change one digit each: a region of about burst * 8 bytes */
			int at = (int)pick((unsigned)(nd - burst + 1));
			for(int b = 0; b < burst; b++)
				*digit[at + b] = (char)('0' + (*digit[at + b] - '0' + 1 + (int)pick(9)) % 10);
		}
		uint64_t before = lg_graph_log_next_id(t);
		lg_prop_t *p = raw_set_json(t, NULL, "doc", 3, json, jl);
		CHECK(p && 0 == lg_graph_txn_error(t));
		uint8_t *b;
		size_t bn;
		CHECK(0 == lg_value_encode(NULL, json, jl, &b, &bn));
		if(nv && lens[nv - 1] == bn && !memcmp(vals[nv - 1], b, bn)){
			lg_mem_free(b);
			lg_mem_free(p);
			continue;
		}
		CHECK(p->id == before && nv < 8192);
		CHECK(0 == lg_graph_txn_split(t)); /* one txn per version: each can be named by a position */
		ids[nv] = p->id;
		vals[nv] = b;
		lens[nv++] = bn;
		lg_mem_free(p);
	}
	CHECK(0 == lg_graph_txn_commit(t));
	lg_graph_close(g);
	g = open_g(path, 1, &t);
	unsigned run = 0, maxrun = 0, whole = 0;
	int prev_splice = 0;
	for(int i = 0; i < nv; i++){
		lg_entry_t *e = lg_graph_entry(t, ids[i]);
		CHECK(e && e->rectype == LG_GRAPH_PROP);
		int cur_splice = ((lg_prop_t *)e)->val == LG_VAL_SPLICE;
		if(cur_splice){
			run++;
		}else{
			run = 0;
			whole++;
		}
		if(run > maxrun)
			maxrun = run;
		lg_mem_free(e);
		int interior = cur_splice && prev_splice && i + 1 < nv && is_splice(t, ids[i + 1]);
		prev_splice = cur_splice;
		if(interior && i % SPLICE_VERIFY_EVERY){
			lg_mem_free(vals[i]);
			continue; /* inside a splice run and off the sampling stride; both ends of every run and every whole value are checked */
		}
		lg_prop_t *p = lg_graph_get(t, "doc", 3, lg_graph_log_txnid(t, ids[i]) + 1); /* as of right after this version's txn */
		CHECK(p && p->id == ids[i]);
		lg_pv_t pv;
		CHECK(0 == lg_graph_prop_value(t, p, &pv));
		CHECK(pv.n == lens[i] && !memcmp(pv.p, vals[i], pv.n));
		lg_graph_pv_free(&pv);
		lg_mem_free(p);
		lg_mem_free(vals[i]);
	}
	printf("splice chain %s: %d versions, %u whole values, longest splice run %u\n", name, nv, whole, maxrun);
	CHECK(maxrun < SPLICE_CKPT_N);
	if(burst > 1) /* the byte rule ended every run well before the count rule would */
		CHECK(maxrun > 0 && maxrun < 20 && whole > 5);
	lg_graph_txn_abort(t);
	lg_graph_close(g);
	free(json);
}

/* ---- size: graph-level set of uuids, the workload of design section 6 ---- */

static void uuid(char *out, uint64_t i){ /* out has room for 37 */
	uint64_t a = i * 0x9e3779b97f4a7c15ULL + 1, b = (i + 7) * 0xc2b2ae3d27d4eb4fULL;
	a ^= a >> 29; b ^= b >> 31;
	snprintf(out, 37, "%08x-%04x-%04x-%04x-%012llx", (unsigned)(a >> 32), (unsigned)(a >> 16) & 0xffff, (unsigned)a & 0xffff, (unsigned)(b >> 48),
	        (unsigned long long)(b & 0xffffffffffffULL));
}

static double now_ms(void){
	struct timespec ts;
	clock_gettime(CLOCK_MONOTONIC, &ts);
	return ts.tv_sec * 1e3 + ts.tv_nsec / 1e6;
}

static off_t fsize(const char *path){
	struct stat st;
	return stat(path, &st) ? -1 : st.st_size;
}

/* pages per named table, read with raw LMDB from the closed file */
static void pages(const char *path, const char *label){
	static const char *const T[] = { "log", "scalar", "scalar_idx", "prop_idx", "propval", "txnlog" };
	MDB_env *env;
	MDB_txn *txn;
	CHECK(0 == mdb_env_create(&env) && 0 == mdb_env_set_maxdbs(env, 32));
	int rc = mdb_env_open(env, path, RAW_MDB_FLAGS | MDB_RDONLY, 0660);
	if(rc)
		fprintf(stderr, "mdb_env_open(%s): %s (%d)\n", path, mdb_strerror(rc), rc);
	CHECK(0 == rc);
	CHECK(0 == mdb_txn_begin(env, NULL, MDB_RDONLY, &txn));
	printf("splice size pages (%s):", label);
	size_t total = 0;
	for(size_t i = 0; i < sizeof T / sizeof *T; i++){
		MDB_dbi dbi;
		MDB_stat st;
		if(mdb_dbi_open(txn, T[i], 0, &dbi))
			continue;
		CHECK(0 == mdb_stat(txn, dbi, &st));
		size_t n = st.ms_branch_pages + st.ms_leaf_pages + st.ms_overflow_pages;
		total += n;
		printf(" %s=%.1fMB", T[i], (double)n * st.ms_psize / 1e6);
	}
	printf(" (tables %.1fMB)\n", (double)total * 4096 / 1e6);
	mdb_txn_abort(txn);
	mdb_env_close(env);
}

static void size_check(const char *dir, int members, int verbose){
	char path[256];
	snprintf(path, sizeof path, "%s/size.db", dir);
	lg_graph_txn_t t;
	lg_graph_t g = open_g(path, 0, &t);
	size_t cap = (size_t)members * 42 + 64;
	char *json = malloc(cap);
	CHECK(json);
	size_t jl = 0;
	json[jl++] = '[';
	/* build up in batches of 1000 appended members per txn, the way a stream of observations arrives */
	CHECK(0 == lg_graph_txn_commit(t));
	int m = 0;
	double t0 = now_ms();
	uint64_t log0 = 0, log1 = 0;
	lg_txnid_t txn0 = 0;
	while(m < members){
		t = t_begin(g, NULL, LG_GRAPH_TXN_NONCANONICAL);
		CHECK(t);
		if(!log0){
			log0 = lg_graph_log_next_id(t);
			txn0 = lg_graph_txn_next_id(t);
		}
		int end = m + 1000 < members ? m + 1000 : members;
		for(; m < end; m++){
			char u[48];
			uuid(u, (uint64_t)m);
			size_t keep = jl;
			if(m)
				json[jl++] = ',';
			jl += (size_t)snprintf(json + jl, cap - jl, "\"%s\"", u);
			json[jl] = ']';
			lg_prop_t *p = raw_set_json(t, NULL, "uuids", 5, json, jl + 1);
			CHECK(p && 0 == lg_graph_txn_error(t));
			lg_mem_free(p);
			(void)keep;
		}
		log1 = lg_graph_log_next_id(t);
		CHECK(0 == lg_graph_txn_commit(t));
	}
	double dt = now_ms() - t0;
	lg_graph_close(g);
	off_t sz = fsize(path);
	if(verbose)
		printf("splice size: %d members of 36-char uuids appended one write each: %.1f MB doc, %.1f MB file (%.1f B/member), %lu log ids, %.2f ms/write\n",
		       members, (double)jl / 1e6, (double)sz / 1e6, (double)sz / members, (unsigned long)(log1 - log0), dt / members);
	pages(path, "after the appends");
	/* the last value must read back whole */
	g = open_g(path, 1, &t);
	lg_prop_t *p = lg_graph_get(t, "uuids", 5, 0);
	CHECK(p);
	lg_pv_t pv;
	CHECK(0 == lg_graph_prop_value(t, p, &pv));
	uint8_t *b;
	size_t bn;
	json[jl] = ']';
	CHECK(0 == lg_value_encode(NULL, json, jl + 1, &b, &bn));
	CHECK(pv.n == bn && !memcmp(pv.p, b, bn));
	lg_graph_pv_free(&pv);
	lg_mem_free(b);
	lg_mem_free(p);
	/* as-of the middle: rebuilt from a checkpoint */
	lg_txnid_t mid = txn0 + 1 + (lg_graph_txn_next_id(t) - txn0 - 1) / 2;
	double a0 = now_ms();
	p = lg_graph_get(t, "uuids", 5, mid);
	CHECK(p);
	CHECK(0 == lg_graph_prop_value(t, p, &pv));
	double a1 = now_ms();
	if(verbose)
		printf("splice size: as-of read at the middle (%zu bytes): %.2f ms\n", pv.n, a1 - a0);
	lg_graph_pv_free(&pv);
	lg_mem_free(p);
	lg_graph_txn_abort(t);
	lg_graph_close(g);
	free(json);
}

static int cmpd(const void *a, const void *b){ double x = *(const double *)a, y = *(const double *)b; return x < y ? -1 : x > y; }

/* design gates (SPLICE_GATES=<members>): one single-member insert per txn into a set of that many uuids at random
 * positions, then an as-of read at every one of those versions */
static void gates(const char *dir, int members, int writes){
	char path[256];
	snprintf(path, sizeof path, "%s/gates.db", dir);
	lg_graph_txn_t t;
	lg_graph_t g = open_g(path, 0, &t);
	size_t jl = 0, cap = (size_t)(members + writes) * 39 + 16;
	char *json = malloc(cap);
	CHECK(json);
	json[jl++] = '[';
	for(int i = 0; i < members; i++){
		char u[48];
		uuid(u, (uint64_t)i);
		jl += (size_t)snprintf(json + jl, cap - jl, "%s\"%s\"", i ? "," : "", u);
	}
	json[jl++] = ']';
	lg_prop_t *p = raw_set_json(t, NULL, "uuids", 5, json, jl);
	CHECK(p && 0 == lg_graph_txn_error(t));
	lg_mem_free(p);
	CHECK(0 == lg_graph_txn_commit(t));
	double *ms = malloc((size_t)writes * sizeof *ms);
	uint64_t *ids = malloc((size_t)writes * sizeof *ids);
	lg_txnid_t *txns = malloc((size_t)writes * sizeof *txns);
	CHECK(ms && ids && txns);
	for(int w = 0; w < writes; w++){
		double t0 = now_ms();
		t = t_begin(g, NULL, LG_GRAPH_TXN_NONCANONICAL);
		CHECK(t);
		char u[48], ins[64];
		uuid(u, (uint64_t)members + (uint64_t)w);
		size_t il = (size_t)snprintf(ins, sizeof ins, "\"%s\",", u);
		size_t at = 1 + 39 * (size_t)pick((unsigned)(members + w));
		memmove(json + at + il, json + at, jl - at);
		memcpy(json + at, ins, il);
		jl += il;
		ids[w] = lg_graph_log_next_id(t);
		txns[w] = lg_graph_txn_next_id(t);
		p = raw_set_json(t, NULL, "uuids", 5, json, jl);
		CHECK(p && 0 == lg_graph_txn_error(t));
		lg_mem_free(p);
		CHECK(0 == lg_graph_txn_commit(t));
		ms[w] = now_ms() - t0;
	}
	lg_graph_close(g);
	qsort(ms, (size_t)writes, sizeof *ms, cmpd);
	printf("splice gates: %d members, %d single-member txns: write p50 %.1f ms, p90 %.1f ms, max %.1f ms\n", members, writes, ms[writes / 2],
	       ms[writes * 9 / 10], ms[writes - 1]);
	pages(path, "gates");
	g = open_g(path, 1, &t);
	for(int pass = 0; pass < 2; pass++){ /* the first pass reads cold pages, the second warm */
	double worst = 0, sum = 0;
	for(int w = 0; w < writes; w++){
		double a0 = now_ms();
		p = lg_graph_get(t, "uuids", 5, txns[w] + 1);
		CHECK(p && p->id == ids[w]);
		lg_pv_t pv;
		CHECK(0 == lg_graph_prop_value(t, p, &pv));
		CHECK(pv.n > 0);
		double a1 = now_ms() - a0;
		lg_graph_pv_free(&pv);
		lg_mem_free(p);
		sum += a1;
		if(a1 > worst)
			worst = a1;
	}
	printf("splice gates: as-of at each of the %d versions (%s): worst %.1f ms, mean %.1f ms\n", writes, pass ? "warm" : "cold", worst, sum / writes);
	}
	lg_graph_txn_abort(t);
	lg_graph_close(g);
	free(json);
	free(ms);
	free(ids);
	free(txns);
}

/* ---- regions: the encoding, the diff, and a write of scattered edits stored as one splice of several regions ---- */

static size_t enc(const char *json, uint8_t **b){
	size_t n;
	CHECK(0 == lg_value_encode(NULL, json, strlen(json), b, &n));
	return n;
}

// the regions lg_splice_diff finds between two documents (JSON) rebuild the second exactly; returns how many there are
static size_t diff_round(const char *aj, const char *bj){
	uint8_t *a, *b, regs[4096], out[4096];
	size_t an = enc(aj, &a), bn = enc(bj, &b), ne, vn, cnt;
	lg_splice_edit_t e[64];
	CHECK(0 == lg_splice_diff(a, an - 1, b, bn - 1, e, 64, &ne)); /* without the document end, as the writer calls it */
	if(ne){
		size_t rn = lg_splice_put(regs, e, ne, b);
		CHECK(rn == lg_splice_size(e, ne) && rn <= sizeof regs);
		CHECK(0 == lg_splice_check(regs, rn, an, &vn, NULL, &cnt) && cnt == ne && vn == bn);
		lg_splice_apply(regs, rn, a, an, out);
		CHECK(!memcmp(out, b, bn));
	}else
		CHECK(an == bn && !memcmp(a, b, an));
	lg_mem_free(a);
	lg_mem_free(b);
	return ne;
}

static void regions(const char *dir){
	/* the encoding: gap len plen payload, to the end; 10 bytes of parent */
	static const uint8_t parent[] = { '0', '1', '2', '3', '4', '5', '6', '7', '8', '9' };
	uint8_t out[32];
	size_t vn, pay, cnt;
	static const uint8_t two[] = { 1, 2, 1, 'a', 3, 0, 2, 'x', 'y' }; /* at 1 replace 2 with "a"; 3 further on insert "xy" */
	CHECK(0 == lg_splice_check(two, sizeof two, sizeof parent, &vn, &pay, &cnt) && vn == 11 && pay == 3 && cnt == 2);
	lg_splice_apply(two, sizeof two, parent, sizeof parent, out);
	CHECK(!memcmp(out, "0a345xy6789", vn));
	static const uint8_t nogap[] = { 1, 1, 0, 0, 0, 1, 'x' }, noop[] = { 1, 0, 0 }, last[] = { 9, 1, 0 }, cut[] = { 0, 0, 3, 'a' };
	CHECK(-1 == lg_splice_check(nogap, sizeof nogap, sizeof parent, NULL, NULL, NULL)); /* a second region with no gap */
	CHECK(-1 == lg_splice_check(noop, sizeof noop, sizeof parent, NULL, NULL, NULL));   /* a region that changes nothing */
	CHECK(-1 == lg_splice_check(last, sizeof last, sizeof parent, NULL, NULL, NULL));   /* the last byte is the document end */
	CHECK(-1 == lg_splice_check(cut, sizeof cut, sizeof parent, NULL, NULL, NULL));     /* payload past the record */
	CHECK(-1 == lg_splice_check(two, 0, sizeof parent, NULL, NULL, NULL));              /* no region at all */

	/* the diff: exact for whatever it is given, element by element where the values are stored as described */
	CHECK(diff_round("[1,2,3]", "[1,2,3]") == 0);
	CHECK(diff_round("[10,20,30,40,50,60,70,80,90]", "[5,10,20,30,40,50,60,70,80,90,95]") == 2);
	CHECK(diff_round("[10,20,30,40,50,60,70,80,90]", "[20,30,40,50,60,70,80,90]") == 1);
	CHECK(diff_round("{\"old\":{\"a\":1},\"x\":\"padding padding\",\"new\":[1,2]}", "{\"old\":{\"a\":2},\"x\":\"padding padding\",\"new\":[1,2,3]}") == 2);
	CHECK(diff_round("{\"a\":1,\"b\":2,\"c\":3}", "{\"a\":1,\"c\":3,\"d\":4}") >= 1);
	CHECK(diff_round("{\"a\":1,\"b\":2}", "{\"b\":2,\"a\":1}") >= 1);      /* out of step: still exact */
	CHECK(diff_round("[3,1,2]", "[2,1,3,0]") >= 1);                         /* not sorted: still exact */
	CHECK(diff_round("{\"a\":[1]}", "[1]") == 1);                           /* another type: the whole value */
	CHECK(diff_round("{\"a\":{\"b\":{\"c\":[1,2,3]}}}", "{\"a\":{\"b\":{\"c\":[1,3]}}}") == 1);

	/* a write of three scattered set members: one splice record of three regions, read back as the value written */
	char path[256], json[4096];
	snprintf(path, sizeof path, "%s/r.db", dir);
	lg_graph_txn_t t;
	lg_graph_t g = open_g(path, 0, &t);
	size_t n = 0;
	n += (size_t)snprintf(json + n, sizeof json - n, "[");
	for(int i = 0; i < 200; i++)
		n += (size_t)snprintf(json + n, sizeof json - n, "%s%d", i ? "," : "", 2 * i);
	snprintf(json + n, sizeof json - n, "]");
	uint8_t *b;
	size_t bn = enc(json, &b);
	lg_prop_t *p = lg_graph_set(t, "s", 1, b, bn);
	CHECK(p && p->val != LG_VAL_SPLICE);
	lg_mem_free(p);
	lg_mem_free(b);
	n = 0;
	n += (size_t)snprintf(json + n, sizeof json - n, "[");
	for(int i = 0; i < 200; i++){
		n += (size_t)snprintf(json + n, sizeof json - n, "%s%d", i ? "," : "", 2 * i);
		if(i == 25 || i == 100 || i == 175)
			n += (size_t)snprintf(json + n, sizeof json - n, ",%d", 2 * i + 1);
	}
	snprintf(json + n, sizeof json - n, "]");
	bn = enc(json, &b);
	p = lg_graph_set(t, "s", 1, b, bn);
	CHECK(p && p->val == LG_VAL_SPLICE);
	lg_splice_t sp;
	CHECK(0 == lg_graph_prop_splice(t, p->id, &sp));
	size_t k;
	CHECK(0 == lg_splice_check(sp.regs, sp.rn, SIZE_MAX, NULL, &pay, &k) && k == 3);
	lg_pv_t pv;
	CHECK(0 == lg_graph_prop_value(t, p, &pv) && pv.n == bn && !memcmp(pv.p, b, bn));
	lg_graph_pv_free(&pv);
	lg_mem_free(p);
	lg_mem_free(b);
	CHECK(0 == lg_graph_txn_commit(t));
	lg_graph_close(g);
	printf("splice regions: ok\n");
}

/* Batches of scattered inserts into a large sorted set: each write adds `batch` members at random places. One splice region
 * per write could only cover the span from the first insert to the last, which is most of the value, so it would be logged
 * whole; a list of regions logs each insert. Reports the file and log growth, and how many versions were spliced. */
static void batch_check(const char *dir, int members, int writes, int batch){
	char path[256];
	snprintf(path, sizeof path, "%s/batch-%d.db", dir, batch);
	const int slots = 2 * (members + writes * batch);
	unsigned char *in = calloc((size_t)slots, 1);
	const size_t cap = (size_t)slots * 12 + 8;
	char *json = malloc(cap);
	CHECK(in && json);
	for(int i = 0; i < members; i++)
		in[2 * i * (slots / 2) / members] = 1; /* spread over the even slots */
	rs = 0x2545f4914f6cdd1dULL;
	lg_graph_txn_t t;
	lg_graph_t g = open_g(path, 0, &t);
	CHECK(0 == lg_graph_txn_commit(t));
	off_t sz0 = 0;
	uint64_t log0 = 0, nsplice = 0;
	size_t jl = 0;
	for(int w = 0; w <= writes; w++){
		if(w) /* the first write is the starting set */
			for(int k = 0; k < batch;){
				int i = (int)pick((unsigned)slots);
				if(!in[i])
					in[i] = 1, k++;
			}
		jl = 0;
		json[jl++] = '[';
		for(int i = 0; i < slots; i++)
			if(in[i])
				jl += (size_t)snprintf(json + jl, cap - jl, "%s\"m-%08d\"", jl > 1 ? "," : "", i);
		json[jl++] = ']';
		t = t_begin(g, NULL, LG_GRAPH_TXN_NONCANONICAL);
		lg_prop_t *p = raw_set_json(t, NULL, "set", 3, json, jl);
		CHECK(p && 0 == lg_graph_txn_error(t));
		nsplice += w && p->val == LG_VAL_SPLICE;
		lg_mem_free(p);
		if(!w)
			log0 = lg_graph_log_next_id(t);
		CHECK(0 == lg_graph_txn_commit(t));
		if(!w){
			lg_graph_close(g);
			sz0 = fsize(path);
			t = NULL;
			g = t_open(NULL, path, 0, NULL);
			CHECK(g);
		}
	}
	lg_graph_close(g);
	const off_t sz = fsize(path);
	printf("splice batch: %d writes of %2d scattered inserts into a %d-member set (%.0f KB): %3lu spliced, %3lu whole; file grew %.2f MB (%.0f B/write)\n",
	       writes, batch, members, (double)jl / 1e3, (unsigned long)nsplice, (unsigned long)(writes - nsplice), (double)(sz - sz0) / 1e6,
	       (double)(sz - sz0) / writes);
	pages(path, "after the batches");
	(void)log0;
	free(in);
	free(json);
}

int main(void){
	char dir[] = "/tmp/lg-splice-XXXXXX";
	t_tmpdir(dir);
	regions(dir);
	differential(dir);
	chain(dir, 6000, SPLICE_CKPT_N + 604, 1, "ckpt-count"); /* one-member edits of a 48 KB array: the count rule decides */
	chain(dir, 100, 120, 10, "ckpt-bytes"); /* regions of ~80 bytes in an 800-byte array: cumulative bytes reach the value size first */
	size_t n = getenv("SPLICE_SIZE_N") ? (size_t)atol(getenv("SPLICE_SIZE_N")) : 5000;
	if(getenv("SPLICE_GATES"))
		gates(dir, atoi(getenv("SPLICE_GATES")), getenv("SPLICE_GATES_W") ? atoi(getenv("SPLICE_GATES_W")) : 130);
	size_t un = n;
	size_check(dir, (int)un, 1);
	for(int b = 1; b <= 16; b *= 4)
		batch_check(dir, 5000, 200, b);
	t_rmtree(dir);
	return 0;
}
