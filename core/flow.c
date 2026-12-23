#define _GNU_SOURCE
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "flow_priv.h"
#include "graph_sys.h"
#include "lg_error_int.h"
#include "lgql_int.h"
#include "ingest.h"
#include "merge.h"
#include "names.h"
#include "tbl.h"
#include "uic.h"

// a flow's query or filter that does not compile is a bad argument of the flow; the parse offset points into the query,
// not into the request that carried it, so it is not passed on
static lg_err_t compile_flow(lg_graph_txn_t txn, const char *query, const char *filter, lg_ql_t **out){
	lg_t *lg = txn_lg(txn);
	lg_err_t e = lg_ql_compile(lg, query, filter, NULL, txn, out);
	if(LG_E_PARSE == e || LG_E_LIMIT == e){
		const char *m = NULL;
		char msg[256];
		lg_last_error(lg, &m);
		snprintf(msg, sizeof msg, "%s", m ? m : "query does not compile");
		lg_set_error(lg, LG_E_BAD_ARG, "%s", msg);
		e = LG_E_BAD_ARG;
	}
	return e;
}

/* ---------------------------------------------------------------- adapter ids */

/*
 * Inside a job an adapter is its id in the `names` table: a uic varint, one byte for the first 127 adapters. The flow, open and
 * queue keys start with it and a task holds it, so no row spells the name out, and a key is as long as its ids and no longer
 * however long the adapter's name is. Because a varint is self-delimiting and prefix-free, the keys of one adapter share the
 * encoded id as a prefix and no other adapter's key does. A name gets the next id (names.c) the first time a flow is
 * configured for it, a task is injected for it, or a flow, task or row of it is restored, and keeps it for the life of the
 * job; ids are never reused. A claim or a read of an unknown name finds nothing and makes no id, so a client cannot grow the
 * table by asking. The tables are walked in id order, the order the adapters first appeared. The ids belong to the job file:
 * a dump carries the names and a restore numbers them again.
 */
size_t aid_put(uint8_t *buf, uint32_t aid){
	uint64_t x = aid;
	size_t at = 0;
	encode(x, buf, at);
	return at;
}

// the id a key starts with: its length in bytes, or 0 when the bytes are not an id
size_t aid_get(const uint8_t *key, size_t kn, uint32_t *aid){
	if(!kn)
		return 0;
	size_t n = enclen(key, 0);
	if(n > kn || n > LG_AID_MAX)
		return 0;
	uint64_t x;
	size_t at = 0;
	decode(x, key, at);
	uint8_t again[LG_AID_MAX];
	if(!x || x > UINT32_MAX || aid_put(again, (uint32_t)x) != n)
		return 0;
	*aid = (uint32_t)x;
	return n;
}

// the id of an adapter's name; 0 when the job has none (nothing in it refers to that adapter, so there is nothing to find)
lg_err_t adapter_find(lg_graph_txn_t txn, const char *name, size_t n, uint32_t *aid){
	*aid = 0;
	if(!n || n > NAME_MAX_LEN)
		return LG_OK;
	lg_err_t r = lg_names_id(txn, LG_NAMES_ADAPTER, name, n, 0, aid);
	if(r == LG_E_NOT_FOUND){
		*aid = 0;
		r = LG_OK;
	}
	return r;
}

// the id of an adapter's name, given one if it has none
lg_err_t adapter_make(lg_graph_txn_t txn, const char *name, size_t n, uint32_t *aid){
	return lg_names_id(txn, LG_NAMES_ADAPTER, name, n, 1, aid);
}

const char *adapter_name(lg_graph_txn_t txn, uint32_t id, size_t *n){
	return lg_names_str(txn, LG_NAMES_ADAPTER, id, n);
}

// a copy of the adapter's name, NUL terminated
lg_err_t adapter_copy(lg_graph_txn_t txn, uint32_t aid, char **out){
	size_t n;
	const char *s = adapter_name(txn, aid, &n);
	if(!s)
		return lg_graph_txn_error(txn) ? lg_graph_txn_error(txn) : LG_E_CORRUPT;
	*out = strndup(s, n);
	return *out ? LG_OK : LG_E_NOMEM;
}

// the flow's key, the adapter id and the fid; also the prefix of its buffered records
size_t flow_key(uint32_t aid, uint64_t fid, uint8_t *buf){
	size_t n = aid_put(buf, aid);
	return n + vint_put(buf + n, fid);
}

// splits a flow key; 0 when the bytes are not one
static int flow_key_get(const uint8_t *key, size_t kn, uint32_t *aid, uint64_t *fid, size_t *used){
	size_t il = aid_get(key, kn, aid);
	const uint8_t *p = key + il;
	if(!il || !vint_get(&p, key + kn, fid))
		return 0;
	*used = (size_t)(p - key);
	return 1;
}

// a record's IDs as varints
size_t ids_put(uint8_t *p, const uint64_t *ids, size_t n){
	size_t at = 0;
	for(size_t i = 0; i < n; i++)
		at += vint_put(p + at, ids[i]);
	return at;
}

// the varint IDs of dn bytes into a malloc'd array; LG_E_CORRUPT unless they are one or more whole varints
lg_err_t ids_get(const uint8_t *p, size_t dn, uint64_t **ids, size_t *n){
	*ids = NULL;
	*n = 0;
	if(!dn)
		return LG_E_CORRUPT;
	uint64_t *v = malloc(dn * sizeof *v); // a varint is at least one byte
	if(!v)
		return LG_E_NOMEM;
	const uint8_t *end = p + dn;
	size_t k = 0;
	while(p < end)
		if(!vint_get(&p, end, &v[k++])){
			free(v);
			return LG_E_CORRUPT;
		}
	*ids = v;
	*n = k;
	return LG_OK;
}

lg_err_t queue_get(const uint8_t *p, size_t dn, lg_txnid_t *pos, uint64_t **ids, size_t *n){
	const uint8_t *q = p;
	*ids = NULL;
	*n = 0;
	if(!vint_get(&q, p + dn, pos) || !*pos)
		return LG_E_CORRUPT;
	return ids_get(q, dn - (size_t)(q - p), ids, n);
}

void flow_free(flow_t *f){
	free(f->name);
	free(f->query);
	free(f->filter);
	lg_ql_free(f->lq);
}

void flows_free(flows_t *fs){
	for(size_t i = 0; i < fs->n; i++)
		flow_free(&fs->v[i]);
	free(fs->v);
	*fs = (flows_t){ 0 };
}

// decodes a stored record (borrowed bytes) into f; name, query and filter are copied
// a flow row's adapter id and settings, and where its query and filter start in data: no lookup, no allocation. 0 when the
// row is malformed.
static int flow_hdr_get(const void *key, size_t kn, const void *data, size_t dlen, uint32_t *aid, flow_hdr_t *h,
                        const char **qf){
	size_t used;
	*h = (flow_hdr_t){ 0 };
	if(!flow_key_get(key, kn, aid, &h->fid, &used) || used != kn)
		return 0;
	// pos, qseq, nq, timeout_ms, limit, flags (enabled 1, autotask 2, current 4), start, rev, query length, query, filter (the rest)
	const uint8_t *p = data, *end = p + dlen;
	uint64_t fl;
	if(!vint_get(&p, end, &h->pos) || !vint_get(&p, end, &h->qseq) || !vint_get(&p, end, &h->nq) ||
	   !vint_get32(&p, end, &h->timeout_ms) || !vint_get32(&p, end, &h->limit) || !vint_get(&p, end, &fl) || fl > 7 ||
	   !vint_get(&p, end, &h->start) || !vint_get(&p, end, &h->rev) ||
	   !vint_get32(&p, end, &h->qlen) || h->qlen > (size_t)(end - p))
		return 0;
	h->enabled = fl & 1;
	h->autotask = (fl >> 1) & 1;
	h->current = (fl >> 2) & 1;
	h->flen = (uint32_t)(end - p - h->qlen);
	*qf = (const char *)p;
	return 1;
}

lg_err_t flow_decode(lg_graph_txn_t txn, flow_t *f, const void *key, size_t kn, const void *data, size_t dlen){
	const char *q;
	if(!flow_hdr_get(key, kn, data, dlen, &f->aid, &f->h, &q))
		return LG_E_CORRUPT;
	f->was = f->h;
	f->dirty = f->fresh = f->refilter = f->clear = 0;
	f->lq = NULL;
	f->name = NULL;
	lg_err_t r = adapter_copy(txn, f->aid, &f->name);
	if(r)
		return r;
	f->query = malloc(f->h.qlen + 1);
	f->filter = malloc(f->h.flen + 1);
	if(!f->query || !f->filter){
		flow_free(f);
		return LG_E_NOMEM;
	}
	memcpy(f->query, q, f->h.qlen);
	f->query[f->h.qlen] = 0;
	memcpy(f->filter, q + f->h.qlen, f->h.flen);
	f->filter[f->h.flen] = 0;
	return LG_OK;
}

lg_err_t flow_put(lg_graph_txn_t txn, uint32_t aid, const flow_hdr_t *h, const char *query, const char *filter){
	size_t qn = strlen(query), fn = strlen(filter);
	uint8_t *buf = malloc(9 * VINT_MAX + qn + fn);
	if(!buf)
		return LG_E_NOMEM;
	size_t n = vint_put(buf, h->pos);
	n += vint_put(buf + n, h->qseq);
	n += vint_put(buf + n, h->nq);
	n += vint_put(buf + n, h->timeout_ms);
	n += vint_put(buf + n, h->limit);
	n += vint_put(buf + n, (uint64_t)((h->enabled ? 1 : 0) | (h->autotask ? 2 : 0) | (h->current ? 4 : 0)));
	n += vint_put(buf + n, h->start);
	n += vint_put(buf + n, h->rev);
	n += vint_put(buf + n, qn);
	memcpy(buf + n, query, qn);
	memcpy(buf + n + qn, filter, fn);
	n += qn + fn;
	uint8_t key[FKEY_MAX];
	size_t kl = flow_key(aid, h->fid, key);
	int ok = tput(txn, LG_GRAPH_TBL_FLOW, key, kl, buf, n);
	free(buf);
	return ok ? LG_OK : sterr(txn, LG_E_INTERNAL);
}

// the adapter's flows, in creation order (none for aid 0, the id of a name the job does not have)
lg_err_t flows_load(lg_graph_txn_t txn, uint32_t aid, flows_t *fs){
	*fs = (flows_t){ 0 };
	if(!aid)
		return LG_OK;
	uint8_t pfx[LG_AID_MAX];
	size_t pl = aid_put(pfx, aid);
	tbl_iter_t it;
	lg_err_t r = tbl_iter_open(txn, &it, LG_GRAPH_TBL_FLOW, pfx, pl);
	if(r)
		return r;
	size_t cap = 0;
	void *key, *data;
	size_t kn, dn;
	while(!r && tbl_iter_next(&it, &key, &kn, &data, &dn)){
		flow_t *x = lg_grow(fs->v, &cap, fs->n + 1, sizeof *x, 4);
		if(!x){
			r = LG_E_NOMEM;
			break;
		}
		fs->v = x;
		if(!(r = flow_decode(txn, &fs->v[fs->n], key, kn, data, dn)))
			fs->n++;
	}
	tbl_iter_close(&it);
	if(r)
		flows_free(fs);
	return r;
}

// the flow of the given query (n bytes); NULL when there is none
flow_t *flows_find_n(const flows_t *fs, const char *query, size_t n){
	for(size_t i = 0; i < fs->n; i++)
		if(fs->v[i].h.qlen == n && !memcmp(fs->v[i].query, query, n))
			return &fs->v[i];
	return NULL;
}

// whether an open task whose flow is f (NULL: it has none, a task outlives its flow) may be served: a disabled flow's tasks wait
int flow_serves(const flow_t *f){
	return !f || f->h.enabled;
}

// the adapter's current flow, the one its config names as its query (NULL: it has no flow)
flow_t *flows_current(const flows_t *fs){
	for(size_t i = 0; i < fs->n; i++)
		if(fs->v[i].h.current)
			return &fs->v[i];
	return NULL;
}

// the flow a selector names: the one with that query, or the current one when query is NULL
flow_t *flows_select(const flows_t *fs, const char *query){
	return query ? flows_find_n(fs, query, strlen(query)) : flows_current(fs);
}

static uint64_t flows_next_fid(const flows_t *fs){
	uint64_t fid = 1;
	for(size_t i = 0; i < fs->n; i++)
		if(fs->v[i].h.fid >= fid)
			fid = fs->v[i].h.fid + 1;
	return fid;
}

// a timeout in milliseconds, 0 only for 0 (never expires): a positive sub-millisecond one rounds up, a huge one saturates
uint32_t us_to_ms(int64_t us){
	int64_t ms = us / 1000 + (us % 1000 != 0);
	return ms > TIMEOUT_MS_MAX ? TIMEOUT_MS_MAX : (uint32_t)ms;
}

// a timeout given in seconds (config, task update): 0 to 4e6, 0 meaning it never expires
lg_err_t secs_to_ms(double s, uint32_t *ms){
	if(!(s >= 0 && s <= 4e6))
		return LG_E_BAD_ARG;
	int64_t us = (int64_t)(s * 1e6);
	*ms = s == 0 ? 0 : us_to_ms(us ? us : 1);
	return LG_OK;
}

lg_err_t parse_num(const uint8_t *v, size_t n, double *out){
	if(v[0] != JSB_NUM || n < 2 || n > 40)
		return LG_E_BAD_ARG;
	char t[48];
	memcpy(t, v + 1, n - 1);
	t[n - 1] = 0;
	char *end;
	*out = strtod(t, &end);
	return *end ? LG_E_BAD_ARG : LG_OK;
}

lg_err_t str_copy(const uint8_t *v, size_t n, char **out){
	if(v[0] != JSB_STR || memchr(v + 1, 0, n - 1))
		return LG_E_BAD_ARG;
	free(*out);
	*out = malloc(n);
	if(!*out)
		return LG_E_NOMEM;
	memcpy(*out, v + 1, n - 1);
	(*out)[n - 1] = 0;
	return LG_OK;
}

static lg_err_t bool_val(const uint8_t *v, uint8_t *out){
	if(v[0] != JSB_TRUE && v[0] != JSB_FALSE)
		return LG_E_BAD_ARG;
	*out = v[0] == JSB_TRUE;
	return LG_OK;
}

static lg_err_t queue_clear(lg_graph_txn_t txn, uint32_t aid, uint64_t fid);

/* ---------------------------------------------------------------- adapter configuration ($adapters)
 *
 * The settings of every flow are the job's graph property $adapters, {NAME: {"query": CURRENT, "flows": {QUERY: {filter,
 * limit, timeout, enabled, autotask, start}}}}, so they have an $updateID and a history as meta and config do. Each flow
 * record keeps a copy of its settings beside its progress (a claim reads the record, not the property), and `rev`, the
 * $updateID its settings last changed in. A write changes the records, then sets the property to what they say when that
 * differs: a write that changes nothing writes nothing.
 */

#define FS_FILTER   1u
#define FS_LIMIT    2u
#define FS_TIMEOUT  4u
#define FS_ENABLED  8u
#define FS_AUTOTASK 16u
#define FS_POS      32u

// the settings a write gives one flow; `set` says which
typedef struct {
	unsigned set;
	char *filter;
	uint32_t limit, timeout_ms;
	uint8_t enabled, autotask;
	int64_t pos; /* a rewind, by the lg-lite rules (pos_resolve) */
} fset_t;

static lg_err_t bad_cfg(lg_graph_txn_t txn, const char *name, const char *what){
	lg_set_error(txn_lg(txn), LG_E_BAD_ARG, "adapter %s: %s", name, what);
	return LG_E_BAD_ARG;
}

// The settings in obj. On the adapter's object (`top`) query, flows and drain are the caller's; on a flow, start and status
// are what a read reports, so a read posted back is taken and they change nothing. Any other member is refused.
static lg_err_t fset_parse(lg_graph_txn_t txn, const char *name, const uint8_t *obj, size_t on, int top, fset_t *s){
	*s = (fset_t){ 0 };
	if(obj[0] != JSB_OBJ)
		return bad_cfg(txn, name, "a flow's settings are a JSON object");
	lg_jw_t w = { obj + 1, obj + on, NULL };
	const uint8_t *k, *v;
	size_t kn, vn;
	int m;
	const char *why = NULL;
	while(!why && (m = lg_jw_member(&w, &k, &kn, &v, &vn)) > 0){
		double d;
		if(top ? KEY_IS(k, kn, "query") || KEY_IS(k, kn, "flows") || KEY_IS(k, kn, "drain") : KEY_IS(k, kn, "start") || KEY_IS(k, kn, "status"))
			continue;
		if(KEY_IS(k, kn, "filter")){
			s->set |= FS_FILTER;
			lg_err_t r = str_copy(v, vn, &s->filter);
			if(r)
				return r == LG_E_NOMEM ? r : bad_cfg(txn, name, "filter is a string");
		}else if(KEY_IS(k, kn, "limit")){
			s->set |= FS_LIMIT;
			if(parse_num(v, vn, &d) || d < 0 || d > LG_FLOW_LIMIT_MAX || d != (double)(uint32_t)d)
				why = "limit is a whole number of records per task, 0 (the default) to 100000";
			else // d is out of range otherwise, and converting it would be undefined
				s->limit = d ? (uint32_t)d : LG_FLOW_LIMIT_DEFAULT;
		}else if(KEY_IS(k, kn, "timeout")){
			s->set |= FS_TIMEOUT;
			if(parse_num(v, vn, &d) || secs_to_ms(d, &s->timeout_ms))
				why = "timeout is seconds, 0 (never expires) to 4e6";
		}else if(KEY_IS(k, kn, "enabled")){
			s->set |= FS_ENABLED;
			if(bool_val(v, &s->enabled))
				why = "enabled is true or false";
		}else if(KEY_IS(k, kn, "autotask")){
			s->set |= FS_AUTOTASK;
			if(bool_val(v, &s->autotask))
				why = "autotask is true or false";
		}else if(KEY_IS(k, kn, "pos")){
			s->set |= FS_POS;
			if(parse_num(v, vn, &d) || d < -9e15 || d > 9e15 || d != (double)(int64_t)d)
				why = "pos is a txn id (>= 1), or 0 or less to count back from now";
			else
				s->pos = (int64_t)d;
		}else{
			why = top ? "unknown member (an adapter takes query, flows, drain, and filter, limit, timeout, enabled, autotask and pos for its current flow)"
			          : "unknown member (a flow takes filter, limit, timeout, enabled, autotask and pos; start and status are read-only)";
		}
	}
	if(!why && m < 0)
		why = "malformed object";
	if(why){
		free(s->filter);
		s->filter = NULL;
		return bad_cfg(txn, name, why);
	}
	return LG_OK;
}

// a position by the lg-lite rules: >= 1 a txn id (at most now), below 1 counts back from now (0 = now; 1, or a negative
// reaching past the start, = the beginning)
static lg_txnid_t pos_resolve(int64_t p, lg_txnid_t now){
	if(p < 1){
		p += (int64_t)now;
		if(p < 1)
			p = 1;
	}
	return (lg_txnid_t)p >= now ? now : (lg_txnid_t)p;
}

// whether a flow's settings (what $adapters holds of it) changed since it was loaded: then its `rev` moves to the write's
static int settings_changed(const flow_t *f){
	const flow_hdr_t *a = &f->h, *b = &f->was;
	return f->fresh || f->refilter || a->limit != b->limit || a->timeout_ms != b->timeout_ms || a->enabled != b->enabled ||
	       a->autotask != b->autotask || a->start != b->start;
}

// s applied to f in place. A filter change leaves queued work alone; only moving pos drops the buffer. The write
// drops it after taking the whole config (config_adapter), so a refused one drops nothing.
static lg_err_t fset_apply(lg_graph_txn_t txn, flow_t *f, const fset_t *s, lg_txnid_t now){
	int restart = 0;
	if((s->set & FS_FILTER) && strcmp(f->filter, s->filter)){
		lg_ql_t *lq = NULL;
		lg_err_t r = compile_flow(txn, f->query, s->filter, &lq);
		lg_ql_free(lq);
		if(r)
			return r;
		char *x = strdup(s->filter);
		if(!x)
			return LG_E_NOMEM;
		free(f->filter);
		f->filter = x;
		f->h.flen = (uint32_t)strlen(x);
		f->refilter = 1;
	}
	if(s->set & FS_LIMIT)
		f->h.limit = s->limit;
	if(s->set & FS_TIMEOUT)
		f->h.timeout_ms = s->timeout_ms;
	if(s->set & FS_ENABLED)
		f->h.enabled = s->enabled;
	if(s->set & FS_AUTOTASK)
		f->h.autotask = s->autotask;
	if(s->set & FS_POS){
		const lg_txnid_t at = pos_resolve(s->pos, now);
		restart |= at != f->h.pos;
		f->h.pos = f->h.start = at;
	}
	if(restart)
		f->clear = 1;
	f->dirty = 1;
	return LG_OK;
}

// a new flow of `query` at the end of fs, its settings from `from` (the current flow) or the defaults, reading the stream
// from where `from` has got to, or from now. `filter` (not NULL) is the one the same write gives, which replaces the inherited
// one, so the query is checked against the filter it will have.
static lg_err_t flow_add(lg_graph_txn_t txn, flows_t *fs, uint32_t aid, const char *name, const char *query, size_t qn,
                         const flow_t *from, const char *filter, lg_txnid_t now, size_t *at){
	flow_hdr_t h = { .timeout_ms = LG_TASK_TIMEOUT_US / 1000, .limit = LG_FLOW_LIMIT_DEFAULT, .enabled = 1, .autotask = 1, .pos = now };
	if(from){
		h = from->h;
		h.qseq = h.nq = 0;
	}
	h.fid = flows_next_fid(fs);
	h.start = h.pos;
	h.current = 0;
	flow_t f = { .aid = aid, .h = h };
	f.name = strdup(name);
	f.query = strndup(query, qn);
	f.filter = strdup(filter ? filter : from ? from->filter : "");
	flow_t *v = realloc(fs->v, (fs->n + 1) * sizeof *v);
	if(!f.name || !f.query || !f.filter || !v){
		if(v)
			fs->v = v;
		flow_free(&f);
		return LG_E_NOMEM;
	}
	f.h.qlen = (uint32_t)qn;
	f.h.flen = (uint32_t)strlen(f.filter);
	lg_ql_t *lq = NULL;
	lg_err_t r = compile_flow(txn, f.query, f.filter, &lq);
	lg_ql_free(lq);
	fs->v = v;
	if(r){
		flow_free(&f);
		return r;
	}
	f.dirty = f.fresh = 1;
	*at = fs->n;
	fs->v[fs->n++] = f;
	return LG_OK;
}

/* One adapter's configuration {query, flows, drain, <settings>}, applied in this order:
 *   flows    {QUERY: settings}: each existing flow adjusted in place (no flow is made here, and none becomes current)
 *   query    when it is not the current flow's: the flow of that query becomes current, made when the adapter has none
 *            (settings from the old current flow, or the defaults for an adapter's first), and reads the stream from where
 *            the old current flow has got to (from now for an adapter's first). The old one is retired: autotask off, its
 *            buffer and open tasks drain, unless drain is false, which drops its buffer and voids its waiting (retry and
 *            idle) tasks; active ones finish. A retired flow made current again keeps its own settings but autotask,
 *            which it takes from the flow it replaces, as it takes the position.
 *   settings filter, limit, timeout, enabled, autotask and pos (a rewind), for the current flow, after the above.
 * `rev` is the $updateID of the write, which a flow whose settings change takes. */
static lg_err_t config_adapter(lg_graph_txn_t txn, const char *name, size_t nlen, const uint8_t *obj, size_t on, uint64_t rev){
	char nm[NAME_MAX_LEN + 1];
	if(!nlen || nlen > NAME_MAX_LEN || memchr(name, 0, nlen)){
		lg_set_error(txn_lg(txn), LG_E_BAD_ARG, "an adapter name is 1 to %d bytes, without NUL", NAME_MAX_LEN);
		return LG_E_BAD_ARG;
	}
	memcpy(nm, name, nlen);
	nm[nlen] = 0;
	if(obj[0] != JSB_OBJ)
		return bad_cfg(txn, nm, "an adapter's configuration is a JSON object");
	const uint8_t *qv = NULL, *fv = NULL, *k, *v;
	size_t qn = 0, fvn = 0, kn, vn;
	int m, drain = 1;
	lg_jw_t w = { obj + 1, obj + on, NULL };
	while((m = lg_jw_member(&w, &k, &kn, &v, &vn)) > 0){
		if(KEY_IS(k, kn, "query")){
			if(v[0] != JSB_STR || vn < 2 || memchr(v + 1, 0, vn - 1))
				return bad_cfg(txn, nm, "query is a non-empty string");
			qv = v + 1;
			qn = vn - 1;
		}else if(KEY_IS(k, kn, "flows")){
			if(v[0] != JSB_OBJ)
				return bad_cfg(txn, nm, "flows is a JSON object {QUERY: settings}");
			fv = v;
			fvn = vn;
		}else if(KEY_IS(k, kn, "drain")){
			if(v[0] != JSB_TRUE && v[0] != JSB_FALSE)
				return bad_cfg(txn, nm, "drain is true or false");
			drain = v[0] == JSB_TRUE;
		}
	}
	if(m < 0)
		return bad_cfg(txn, nm, "malformed object");
	fset_t top;
	lg_err_t err = fset_parse(txn, nm, obj, on, 1, &top);
	if(err)
		return err;
	const lg_txnid_t now = lg_graph_txn_next_id(txn);
	flows_t fs = { 0 };
	uint32_t aid;
	char *retired = NULL; // with drain false: the query whose waiting tasks are voided
	if(!(err = adapter_find(txn, name, nlen, &aid)))
		err = flows_load(txn, aid, &fs);
	if(!err && fv){
		lg_jw_t fw = { fv + 1, fv + fvn, NULL };
		while(!err && (m = lg_jw_member(&fw, &k, &kn, &v, &vn)) > 0){
			flow_t *f = flows_find_n(&fs, (const char *)k, kn);
			if(!f){
				lg_set_error(txn_lg(txn), LG_E_BAD_ARG, "adapter %s: flows: no flow of query \"%.*s\" (a flow is made by setting the adapter's query)",
				             nm, (int)kn, (const char *)k);
				err = LG_E_BAD_ARG;
				break;
			}
			fset_t s;
			if(!(err = fset_parse(txn, nm, v, vn, 0, &s)))
				err = fset_apply(txn, f, &s, now);
			free(s.filter);
		}
		if(!err && m < 0)
			err = bad_cfg(txn, nm, "malformed flows object");
	}
	flow_t *cur = err ? NULL : flows_current(&fs);
	if(!err && qv && !(cur && cur->h.qlen == qn && !memcmp(cur->query, qv, qn))){
		const size_t ci = cur ? (size_t)(cur - fs.v) : 0;
		flow_t *t = flows_find_n(&fs, (const char *)qv, qn);
		size_t ti = t ? (size_t)(t - fs.v) : 0;
		if(!t)
			err = flow_add(txn, &fs, aid, nm, (const char *)qv, qn, cur, top.set & FS_FILTER ? top.filter : NULL, now, &ti);
		else if(cur){ // a retired flow made current again
			t->h.autotask = cur->h.autotask;
			t->h.pos = t->h.start = cur->h.pos;
		}
		if(!err){
			fs.v[ti].h.current = 1;
			fs.v[ti].dirty = 1;
		}
		if(!err && cur){
			flow_t *o = &fs.v[ci];
			o->h.current = o->h.autotask = 0;
			o->dirty = 1;
			if(!drain){
				o->clear = 1;
				if(!(retired = strdup(o->query)))
					err = LG_E_NOMEM;
			}
		}
	}else if(!err && !cur){
		err = bad_cfg(txn, nm, "the adapter has no flow yet: give its query");
	}
	if(!err && top.set)
		err = fset_apply(txn, flows_current(&fs), &top, now);
	free(top.filter);
	if(!err && !aid && fs.n)
		err = adapter_make(txn, name, nlen, &aid);
	for(size_t i = 0; !err && i < fs.n; i++){
		flow_t *f = &fs.v[i];
		if(!f->dirty)
			continue;
		f->aid = aid;
		if(settings_changed(f))
			f->h.rev = rev;
		if(f->clear && f->h.nq && !(err = queue_clear(txn, aid, f->h.fid)))
			f->h.nq = 0;
		if(!err)
			err = flow_put(txn, aid, &f->h, f->query, f->filter);
	}
	if(!err && retired)
		err = tasks_void_flow(txn, nm, retired);
	free(retired);
	flows_free(&fs);
	return err ? err : lg_graph_txn_error(txn);
}

// a flow's settings as a config gives them; $adapters and a read add its start
static void emit_settings(lg_jbuf_t *out, const flow_t *f){
	char t[40];
	lg_w_key(out, "filter");
	lg_w_str(out, f->filter, f->h.flen);
	lg_w_key(out, "limit");
	lg_w_u64(out, f->h.limit);
	snprintf(t, sizeof t, "%.3f", f->h.timeout_ms / 1000.0);
	lg_w_key(out, "timeout");
	lg_w_num(out, t);
	lg_w_key(out, "enabled");
	lg_jbuf_byte(out, f->h.enabled ? JSB_TRUE : JSB_FALSE);
	lg_w_key(out, "autotask");
	lg_jbuf_byte(out, f->h.autotask ? JSB_TRUE : JSB_FALSE);
}

// where the flow was made or last rewound to: in $adapters and a read, not in a config (that rewinds with pos)
static void emit_start(lg_jbuf_t *out, const flow_t *f){
	lg_w_key(out, "start");
	lg_w_u64(out, f->h.start);
}

// calls fn with each adapter's flows (in creation order), adapters in id order
typedef lg_err_t (*each_fn)(lg_graph_txn_t txn, const flows_t *fs, void *ud);
static lg_err_t each_adapter(lg_graph_txn_t txn, each_fn fn, void *ud){
	tbl_iter_t it;
	lg_err_t r = tbl_iter_open(txn, &it, LG_GRAPH_TBL_FLOW, NULL, 0);
	if(r)
		return r;
	uint32_t last = 0;
	void *key, *data;
	size_t kn, dn;
	while(!r && tbl_iter_next(&it, &key, &kn, &data, &dn)){
		uint32_t aid;
		uint64_t fid;
		size_t used;
		if(!flow_key_get(key, kn, &aid, &fid, &used) || used != kn){
			r = LG_E_CORRUPT;
			break;
		}
		if(aid == last)
			continue;
		last = aid;
		flows_t fs;
		if(!(r = flows_load(txn, aid, &fs))){
			// the walk saw a row of this adapter, so none loaded means a read failed under it
			r = fs.n ? fn(txn, &fs, ud) : lg_graph_txn_error(txn) ? lg_graph_txn_error(txn) : LG_E_CORRUPT;
			flows_free(&fs);
		}
	}
	tbl_iter_close(&it);
	return r ? r : lg_graph_txn_error(txn);
}

// NAME: {"query": CURRENT, "flows": {QUERY: {settings}}}, as $adapters holds it
static lg_err_t render_adapter(lg_graph_txn_t txn, const flows_t *fs, void *ud){
	(void)txn;
	lg_jbuf_t *out = ud;
	const flow_t *cur = flows_current(fs);
	lg_w_key(out, fs->v[0].name);
	lg_jbuf_byte(out, JSB_OBJ);
	if(cur){
		lg_w_key(out, "query");
		lg_w_str(out, cur->query, cur->h.qlen);
	}
	lg_w_key(out, "flows");
	lg_jbuf_byte(out, JSB_OBJ);
	for(size_t i = 0; i < fs->n; i++){
		lg_w_key(out, fs->v[i].query);
		lg_jbuf_byte(out, JSB_OBJ);
		emit_settings(out, &fs->v[i]);
		emit_start(out, &fs->v[i]);
		lg_jbuf_byte(out, JSB_OBJ_END);
	}
	lg_jbuf_byte(out, JSB_OBJ_END);
	lg_jbuf_byte(out, JSB_OBJ_END);
	return LG_OK;
}

// $adapters set to what the flow records say, when it does not already
static lg_err_t adapters_sync(lg_graph_txn_t txn){
	lg_jbuf_t b = { 0 };
	lg_jbuf_byte(&b, JSB_OBJ);
	lg_err_t r = each_adapter(txn, render_adapter, &b);
	lg_jbuf_byte(&b, JSB_OBJ_END);
	lg_jbuf_byte(&b, JSB_DOC_END); // a stored value is a whole document
	if(!r && b.err)
		r = LG_E_NOMEM;
	if(!r){
		lg_prop_t *p = lg_graph_get(txn, LG_GRAPH_SYS_ADAPTERS, sizeof(LG_GRAPH_SYS_ADAPTERS) - 1, 0);
		lg_pv_t v = { NULL, 0, NULL };
		if(p)
			r = lg_graph_prop_value(txn, p, &v);
		else
			r = lg_graph_txn_error(txn);
		lg_mem_free(p);
		if(!r && !(v.p ? v.n == b.n && !memcmp(v.p, b.p, b.n) : b.n == 3)){ // no flows and no property: nothing to say
			lg_prop_t *sp = lg_graph_sys_set(txn, LG_GRAPH_SYS_ADAPTERS, sizeof(LG_GRAPH_SYS_ADAPTERS) - 1, b.p, b.n);
			if(sp)
				lg_mem_free(sp);
			else
				r = lg_graph_txn_error(txn) ? lg_graph_txn_error(txn) : LG_E_INTERNAL;
		}
		lg_graph_pv_free(&v);
	}
	free(b.p);
	return r;
}

lg_txnid_t lg_job_adapters_update_id(lg_graph_txn_t txn, lg_txnid_t asof){
	lg_prop_t *p = lg_graph_get(txn, LG_GRAPH_SYS_ADAPTERS, sizeof(LG_GRAPH_SYS_ADAPTERS) - 1, asof);
	if(!p)
		return 0;
	const lg_txnid_t t = lg_graph_prop_update_id(txn, p, asof);
	lg_mem_free(p);
	return t;
}

lg_err_t lg_flow_config(lg_graph_txn_t txn, const uint8_t *obj, size_t n){
	if(n < 2 || obj[0] != JSB_OBJ)
		return LG_E_BAD_ARG;
	lg_jbuf_t uniq = { 0 };
	if(lg_obj_dedupe_top(&uniq, obj, n)){ // an adapter named twice: the last config wins
		free(uniq.p);
		return LG_E_NOMEM;
	}
	if(uniq.n){
		obj = uniq.p;
		n = uniq.n;
	}
	const uint64_t rev = lg_graph_txn_next_id(txn);
	lg_err_t r = LG_OK;
	lg_jw_t w = { obj + 1, obj + n, NULL };
	const uint8_t *key, *v;
	size_t kn, vn;
	int m;
	while(!r && (m = lg_jw_member(&w, &key, &kn, &v, &vn)) > 0)
		if(!kn || *key != '$') // the body's own '$' names are the caller's (ingest checks them)
			r = config_adapter(txn, (const char *)key, kn, v, vn, rev);
	if(!r && m < 0)
		r = LG_E_BAD_ARG;
	free(uniq.p);
	if(!r)
		r = adapters_sync(txn);
	return r ? r : lg_graph_txn_error(txn);
}

/*
 * Catch-up, lg-lite's ffwd: as a write closes transaction `id`, each enabled autotask flow whose bookmark rests on it (the
 * flow had read everything before it) reads that one transaction, and when it holds no match the bookmark moves past it.
 * A caught-up flow then has stream to read only once a write has matched it, so flow_pending, the backlog's `ready`, the
 * index row and a claim's search pass over writes the flow ignores. A flow that is behind is left for the claim that
 * builds its next task, which reads the transactions one at a time anyway (flow_build).
 */
lg_err_t lg_flows_ffwd(lg_graph_txn_t txn, lg_txnid_t id){
	flows_t fs = { 0 };
	size_t cap = 0;
	tbl_iter_t it;
	lg_err_t r = tbl_iter_open(txn, &it, LG_GRAPH_TBL_FLOW, NULL, 0);
	if(r)
		return r;
	void *key, *data;
	size_t kn, dn;
	lg_t *lg = txn_lg(txn);
	// Catching up only saves a later claim a read, so a flow it cannot decide on (a row it cannot decode, a query that
	// does not compile, the query budget running out) keeps its bookmark rather than failing the write; a storage error
	// still fails it.
	while(!r && tbl_iter_next(&it, &key, &kn, &data, &dn)){
		// most flows are not caught up at this txn: their settings alone say so, without the full decode
		uint32_t aid;
		flow_hdr_t h;
		const char *qf;
		if(flow_hdr_get(key, kn, data, dn, &aid, &h, &qf) && !(h.enabled && h.autotask && h.pos == id))
			continue;
		flow_t f;
		if(flow_decode(txn, &f, key, kn, data, dn)){
			if(!(r = lg_graph_txn_error(txn)))
				lg_err_clear(lg);
			continue;
		}
		int matched = 1;
		if(f.h.enabled && f.h.autotask && f.h.pos == id){
			lg_ql_budget_t bud;
			lg_ql_budget_init(&bud, lg);
			lg_ql_iter_t *qi = NULL;
			lg_err_t qr = lg_ql_compile(lg, f.query, f.filter[0] ? f.filter : NULL, NULL, txn, &f.lq);
			if(!qr && !(qr = lg_ql_open_stream(txn, f.lq, id, id + 1, &bud, NULL, &qi))){
				size_t w = lg_ql_len(f.lq);
				uint64_t m[w ? w : 1];
				int got = lg_ql_next(qi, m);
				if(got < 0)
					qr = lg_ql_iter_error(qi);
				matched = got != 0;
			}
			lg_ql_close(qi);
			if(qr){
				matched = 1;
				if(!(r = lg_graph_txn_error(txn)))
					lg_err_clear(lg);
			}
		}
		if(r || matched){
			flow_free(&f);
			continue;
		}
		flow_t *v = lg_grow(fs.v, &cap, fs.n + 1, sizeof *v, 8); // written after the walk, not under it
		if(!v){
			flow_free(&f);
			r = LG_E_NOMEM;
			break;
		}
		fs.v = v;
		f.h.pos = id + 1;
		fs.v[fs.n++] = f;
	}
	tbl_iter_close(&it);
	for(size_t i = 0; !r && i < fs.n; i++)
		r = flow_put(txn, fs.v[i].aid, &fs.v[i].h, fs.v[i].query, fs.v[i].filter);
	flows_free(&fs);
	return r ? r : lg_graph_txn_error(txn);
}

// the flow is enabled and has records buffered or (autotask) a stream that has moved past its bookmark: a claim may build a task
int flow_pending(lg_graph_txn_t txn, const flow_t *f){
	return f->h.enabled && (f->h.nq || (f->h.autotask && f->h.pos < lg_graph_txn_next_id(txn)));
}

// the flow's open tasks, and whether a claim could take one of them at `now` (a retry, or an active task whose timeout has passed)
static lg_err_t flow_tasks(lg_graph_txn_t txn, const flow_t *f, int64_t now, uint64_t *n, int *ready){
	*n = 0;
	*ready = 0;
	uint8_t pfx[LG_AID_MAX];
	size_t pl = aid_put(pfx, f->aid);
	tbl_iter_t it;
	lg_err_t r = tbl_iter_open(txn, &it, LG_GRAPH_TBL_OPEN, pfx, pl);
	if(r)
		return r;
	void *key, *data;
	size_t kn, dn;
	const char *q;
	size_t qn;
	int64_t at;
	while(tbl_iter_next(&it, &key, &kn, &data, &dn))
		if(open_entry(key, kn, pl, data, dn, &at, NULL, &q, &qn) && qn == f->h.qlen && !memcmp(q, f->query, qn)){
			(*n)++;
			*ready |= at <= now;
		}
	tbl_iter_close(&it);
	return LG_OK;
}

// the flow's open tasks and its active flag: the job and the flow are enabled and a claim could take work at `now` (an open
// task that is ready, buffered records or stream still to read), the same rule as the backlog's `ready`
static lg_err_t flow_status(lg_graph_txn_t txn, const flow_t *f, int64_t now, int job_enabled, uint64_t *tasks, int *active){
	int ready;
	lg_err_t r = flow_tasks(txn, f, now, tasks, &ready);
	*active = !r && job_enabled && f->h.enabled && (ready || flow_pending(txn, f));
	return r;
}

static lg_err_t job_enabled(lg_graph_txn_t txn, int *on){
	lg_job_settings_t js;
	lg_err_t r = lg_job_settings_get(txn, &js);
	*on = !r && lg_job_runs(&js);
	return r;
}

typedef struct { lg_jbuf_t *out; int64_t now; int job_on; } view_t;

// "query": CURRENT, "flows": {QUERY: {settings, "status": {pos, qlen, tasks, active}}}: an adapter's members in a read
static lg_err_t view_members(lg_graph_txn_t txn, const flows_t *fs, const view_t *vw){
	lg_jbuf_t *out = vw->out;
	const flow_t *cur = flows_current(fs);
	if(cur){
		lg_w_key(out, "query");
		lg_w_str(out, cur->query, cur->h.qlen);
	}
	lg_w_key(out, "flows");
	lg_jbuf_byte(out, JSB_OBJ);
	for(size_t i = 0; i < fs->n; i++){
		const flow_t *f = &fs->v[i];
		uint64_t tasks;
		int active;
		lg_err_t r = flow_status(txn, f, vw->now, vw->job_on, &tasks, &active);
		if(r)
			return r;
		lg_w_key(out, f->query);
		lg_jbuf_byte(out, JSB_OBJ);
		emit_settings(out, f);
		emit_start(out, f);
		lg_w_key(out, "status");
		lg_jbuf_byte(out, JSB_OBJ);
		lg_w_key(out, "pos");
		lg_w_u64(out, f->h.pos);
		lg_w_key(out, "qlen");
		lg_w_u64(out, f->h.nq);
		lg_w_key(out, "tasks");
		lg_w_u64(out, tasks);
		lg_w_key(out, "active");
		lg_jbuf_byte(out, active ? JSB_TRUE : JSB_FALSE);
		lg_jbuf_byte(out, JSB_OBJ_END);
		lg_jbuf_byte(out, JSB_OBJ_END);
	}
	lg_jbuf_byte(out, JSB_OBJ_END);
	return LG_OK;
}

static lg_err_t view_adapter(lg_graph_txn_t txn, const flows_t *fs, void *ud){
	const view_t *vw = ud;
	lg_w_key(vw->out, fs->v[0].name);
	lg_jbuf_byte(vw->out, JSB_OBJ);
	lg_err_t r = view_members(txn, fs, vw);
	lg_jbuf_byte(vw->out, JSB_OBJ_END);
	return r;
}

// opens a read: {"$updateID": N, "$last_modified": T (once written)
static lg_err_t view_open(lg_graph_txn_t txn, lg_jbuf_t *out){
	const lg_txnid_t t = lg_job_adapters_update_id(txn, 0);
	if(!t && lg_graph_txn_error(txn))
		return lg_graph_txn_error(txn);
	lg_jbuf_byte(out, JSB_OBJ);
	lg_w_keyn(out, "$updateID", 9);
	lg_w_u64(out, t);
	if(t){
		lg_w_keyn(out, "$last_modified", 14);
		lg_w_stamp(out, lg_graph_txn_stamp(txn, t));
	}
	return LG_OK;
}

lg_err_t lg_flow_config_get(lg_graph_txn_t txn, int64_t now, lg_jbuf_t *out){
	view_t vw = { out, now, 0 };
	lg_err_t r = job_enabled(txn, &vw.job_on);
	if(!r)
		r = view_open(txn, out);
	if(!r)
		r = each_adapter(txn, view_adapter, &vw);
	lg_jbuf_byte(out, JSB_OBJ_END);
	return r ? r : out->err ? LG_E_NOMEM : LG_OK;
}

lg_err_t lg_flow_get(lg_graph_txn_t txn, const char *name, int64_t now, lg_jbuf_t *out){
	view_t vw = { out, now, 0 };
	lg_err_t r = job_enabled(txn, &vw.job_on);
	if(r)
		return r;
	flows_t fs;
	uint32_t aid;
	if(!(r = name && *name ? adapter_find(txn, name, strlen(name), &aid) : LG_E_NOT_FOUND) && !(r = flows_load(txn, aid, &fs))){
		if(!fs.n){
			r = lg_graph_txn_error(txn) ? lg_graph_txn_error(txn) : LG_E_NOT_FOUND;
		}else if(!(r = view_open(txn, out))){
			r = view_members(txn, &fs, &vw);
			lg_jbuf_byte(out, JSB_OBJ_END);
		}
		flows_free(&fs);
	}
	if(!r)
		r = lg_graph_txn_error(txn); // flow_tasks counts through iterators that leave a failure on the txn
	return r ? r : out->err ? LG_E_NOMEM : LG_OK;
}

lg_err_t lg_flow_set(lg_graph_txn_t txn, const char *adapter, const lg_flow_cfg_t *c){
	if(!adapter || !*adapter || !c)
		return LG_E_BAD_ARG;
	if(*adapter == '$'){ // lg_flow_config leaves a body's '$' names to ingest, so this one would be skipped, not stored
		lg_set_error(txn_lg(txn), LG_E_BAD_ARG, "an adapter name cannot start with $");
		return LG_E_BAD_ARG;
	}
	lg_jbuf_t b = { 0 };
	lg_jbuf_byte(&b, JSB_OBJ);
	lg_w_key(&b, adapter);
	lg_jbuf_byte(&b, JSB_OBJ);
	if(c->query){
		lg_w_key(&b, "query");
		lg_w_str(&b, c->query, strlen(c->query));
	}
	if(c->set & LG_FLOW_SET_FILTER){
		lg_w_key(&b, "filter");
		lg_w_str(&b, c->filter ? c->filter : "", c->filter ? strlen(c->filter) : 0);
	}
	if(c->set & LG_FLOW_SET_LIMIT){
		lg_w_key(&b, "limit");
		lg_w_u64(&b, c->limit);
	}
	if(c->set & LG_FLOW_SET_TIMEOUT){
		char t[40];
		snprintf(t, sizeof t, "%.3f", c->timeout_ms / 1000.0);
		lg_w_key(&b, "timeout");
		lg_w_num(&b, t);
	}
	if(c->set & LG_FLOW_SET_ENABLED){
		lg_w_key(&b, "enabled");
		lg_jbuf_byte(&b, c->enabled ? JSB_TRUE : JSB_FALSE);
	}
	if(c->set & LG_FLOW_SET_AUTOTASK){
		lg_w_key(&b, "autotask");
		lg_jbuf_byte(&b, c->autotask ? JSB_TRUE : JSB_FALSE);
	}
	if(c->set & LG_FLOW_SET_POS){
		char t[40];
		snprintf(t, sizeof t, "%lld", (long long)c->pos);
		lg_w_key(&b, "pos");
		lg_w_num(&b, t);
	}
	if(c->set & LG_FLOW_SET_DRAIN){
		lg_w_key(&b, "drain");
		lg_jbuf_byte(&b, c->drain ? JSB_TRUE : JSB_FALSE);
	}
	lg_jbuf_byte(&b, JSB_OBJ_END);
	lg_jbuf_byte(&b, JSB_OBJ_END);
	lg_err_t r = b.err ? LG_E_NOMEM : lg_flow_config(txn, b.p, b.n);
	free(b.p);
	return r;
}

struct lg_flow_iter {
	lg_flow_info_t *v;
	size_t n, i;
};

lg_err_t lg_flow_open(lg_graph_txn_t txn, const char *adapter, int64_t now, lg_flow_iter_t **out){
	*out = NULL;
	int job_on;
	lg_err_t jr = job_enabled(txn, &job_on);
	if(jr)
		return jr;
	uint8_t pfx[LG_AID_MAX];
	size_t pl = 0;
	if(adapter){
		uint32_t aid;
		lg_err_t r = adapter_find(txn, adapter, strlen(adapter), &aid);
		if(r)
			return r;
		if(!aid)
			return LG_E_NOT_FOUND;
		pl = aid_put(pfx, aid);
	}
	tbl_iter_t it;
	lg_err_t r = tbl_iter_open(txn, &it, LG_GRAPH_TBL_FLOW, adapter ? pfx : NULL, pl);
	if(r)
		return r;
	lg_flow_iter_t *fi = calloc(1, sizeof *fi);
	if(!fi)
		r = LG_E_NOMEM;
	void *key, *data;
	size_t kn, dn;
	while(!r && tbl_iter_next(&it, &key, &kn, &data, &dn)){
		flow_t f;
		if((r = flow_decode(txn, &f, key, kn, data, dn)))
			break;
		uint64_t tasks;
		int active;
		if(!(r = flow_status(txn, &f, now, job_on, &tasks, &active))){
			lg_flow_info_t i = { strdup(f.name), strdup(f.query), strdup(f.filter), f.h.limit, f.h.timeout_ms, f.h.pos,
			                     f.h.nq, tasks, f.h.start, f.h.enabled, f.h.autotask, f.h.current, active };
			lg_flow_info_t *v = i.adapter && i.query && i.filter ? realloc(fi->v, (fi->n + 1) * sizeof *v) : NULL;
			if(v){
				fi->v = v;
				fi->v[fi->n++] = i;
			}else{
				free((char *)i.adapter);
				free((char *)i.query);
				free((char *)i.filter);
				r = LG_E_NOMEM;
			}
		}
		flow_free(&f);
	}
	tbl_iter_close(&it);
	if(!r)
		r = lg_graph_txn_error(txn);
	if(!r && adapter && !fi->n)
		r = LG_E_NOT_FOUND;
	if(r){
		lg_flow_close(fi);
		return r;
	}
	*out = fi;
	return LG_OK;
}

const lg_flow_info_t *lg_flow_next(lg_flow_iter_t *fi){
	return fi->i < fi->n ? &fi->v[fi->i++] : NULL;
}

void lg_flow_close(lg_flow_iter_t *fi){
	if(!fi)
		return;
	for(size_t i = 0; i < fi->n; i++){
		free((char *)fi->v[i].adapter);
		free((char *)fi->v[i].query);
		free((char *)fi->v[i].filter);
	}
	free(fi->v);
	free(fi);
}

// NAME: {query, settings, "pos": 1}: the adapter's current flow as the config a clone gives the new job, reading the copied
// data from the start. Retired flows stay behind: they only drain tasks, and a clone copies none.
static lg_err_t overlay_adapter(lg_graph_txn_t txn, const flows_t *fs, void *ud){
	(void)txn;
	lg_jbuf_t *out = ud;
	const flow_t *cur = flows_current(fs);
	if(!cur)
		return LG_OK;
	lg_w_key(out, cur->name);
	lg_jbuf_byte(out, JSB_OBJ);
	lg_w_key(out, "query");
	lg_w_str(out, cur->query, cur->h.qlen);
	emit_settings(out, cur);
	lg_w_key(out, "pos");
	lg_w_u64(out, 1);
	lg_jbuf_byte(out, JSB_OBJ_END);
	return LG_OK;
}

lg_err_t lg_flow_overlay(lg_graph_txn_t txn, lg_jbuf_t *out){
	lg_jbuf_byte(out, JSB_OBJ);
	lg_err_t r = each_adapter(txn, overlay_adapter, out);
	lg_jbuf_byte(out, JSB_OBJ_END);
	return r ? r : out->err ? LG_E_NOMEM : LG_OK;
}

/* ---------------------------------------------------------------- record buffer */

/*
 * What a flow's stream yields beyond the task being built waits here, oldest first, and the flow's next tasks take
 * from it before they read the stream again. Keyed by the flow's key (adapter id, fid) and the sequence, a varint;
 * the value is the record's IDs, varints. The flow header counts the records (`nq`) and numbers them (`qseq`).
 */
#define QKEY_MAX LG_QUEUE_KEY_MAX
#define QCLEAR_BATCH 256

static size_t queue_key(uint32_t aid, uint64_t fid, uint64_t seq, uint8_t *buf){
	size_t n = flow_key(aid, fid, buf);
	return n + vint_put(buf + n, seq);
}

// the sequence in a key of kn bytes whose flow part (the prefix) is pl bytes; 0 when the rest is not one varint
int queue_seq(const uint8_t *key, size_t kn, size_t pl, uint64_t *seq){
	const uint8_t *p = key + pl;
	return kn > pl && vint_get(&p, key + kn, seq) && p == key + kn;
}

lg_err_t queue_push(lg_graph_txn_t txn, flow_t *f, const uint64_t *ids, size_t n, lg_txnid_t pos){
	uint8_t key[QKEY_MAX];
	size_t kl = queue_key(f->aid, f->h.fid, f->h.qseq, key);
	uint8_t *v = malloc((n + 1) * VINT_MAX);
	if(!v)
		return LG_E_NOMEM;
	const size_t hl = vint_put(v, pos);
	int ok = tput(txn, LG_GRAPH_TBL_QUEUE, key, kl, v, hl + ids_put(v + hl, ids, n));
	free(v);
	if(!ok)
		return sterr(txn, LG_E_INTERNAL);
	f->h.qseq++;
	f->h.nq++;
	return LG_OK;
}

// deletes the buffered records with the given sequences; the table must not change under an iterator, so this runs after
void queue_del(lg_graph_txn_t txn, uint32_t aid, uint64_t fid, const uint64_t *seqs, size_t n){
	uint8_t key[QKEY_MAX];
	for(size_t i = 0; i < n; i++)
		tdel(txn, LG_GRAPH_TBL_QUEUE, key, queue_key(aid, fid, seqs[i], key));
}

static lg_err_t queue_clear(lg_graph_txn_t txn, uint32_t aid, uint64_t fid){
	uint8_t pfx[FKEY_MAX];
	size_t pl = flow_key(aid, fid, pfx);
	for(;;){
		tbl_iter_t it;
		lg_err_t r = tbl_iter_open(txn, &it, LG_GRAPH_TBL_QUEUE, pfx, pl);
		if(r)
			return r;
		uint64_t seqs[QCLEAR_BATCH];
		size_t ns = 0;
		void *key, *data;
		size_t kn, dn;
		while(ns < QCLEAR_BATCH && tbl_iter_next(&it, &key, &kn, &data, &dn)){
			if(!queue_seq(key, kn, pl, &seqs[ns])){
				r = LG_E_CORRUPT;
				break;
			}
			ns++;
		}
		tbl_iter_close(&it);
		if(r || !ns)
			return r ? r : lg_graph_txn_error(txn); // an iterator stops early on a failure it leaves on the txn
		queue_del(txn, aid, fid, seqs, ns);
		if((r = lg_graph_txn_error(txn))) // a delete that failed would leave its rows to be found again, forever
			return r;
	}
}

int in_list(const char *const *l, const char *s, size_t n){
	for(; *l; l++)
		if(strlen(*l) == n && !memcmp(*l, s, n))
			return 1;
	return 0;
}

static lg_err_t top_value(const void *body, size_t len, const uint8_t **v, size_t *vn){
	const uint8_t *b = body;
	if(len < 3 || b[len - 1] != JSB_DOC_END)
		return LG_E_BAD_ARG;
	lg_jw_t top = { b, b + len - 1, NULL };
	if(!lg_jw_value(&top, v, vn) || top.p != top.end)
		return LG_E_BAD_ARG;
	return LG_OK;
}

lg_err_t top_object(const void *body, size_t len, const uint8_t **obj, size_t *on){
	const uint8_t *b = body;
	if(len < 1 || b[0] != JSB_OBJ)
		return LG_E_BAD_ARG;
	return top_value(body, len, obj, on);
}

// a number or an array of numbers -> heap array
lg_err_t id_list(const uint8_t *v, size_t vn, uint64_t **out, size_t *n){
	const uint8_t *e = NULL;
	size_t en = 0, cnt = 0;
	if(v[0] == JSB_NUM){
		cnt = 1;
	}else if(v[0] == JSB_ARR){
		lg_jw_t c = { v + 1, v + vn, NULL };
		while(c.p < c.end && *c.p != JSB_ARR_END){
			if(!lg_jw_value(&c, &e, &en))
				return LG_E_BAD_ARG;
			cnt++;
		}
	}else{
		return LG_E_BAD_ARG;
	}
	uint64_t *l = malloc((cnt ? cnt : 1) * sizeof *l);
	if(!l)
		return LG_E_NOMEM;
	if(v[0] == JSB_NUM){
		if(num_u64(v, vn, &l[0], UINT64_MAX >> 1)){
			free(l);
			return LG_E_BAD_ARG;
		}
	}else{
		lg_jw_t w = { v + 1, v + vn, NULL };
		for(size_t i = 0; i < cnt; i++){
			if(!lg_jw_value(&w, &e, &en) || num_u64(e, en, &l[i], UINT64_MAX >> 1)){
				free(l);
				return LG_E_BAD_ARG;
			}
		}
	}
	*out = l;
	*n = cnt;
	return LG_OK;
}

/* ---------------------------------------------------------------- dump / restore (see dump.h) */

lg_err_t lg_flow_dump(lg_graph_txn_t txn, lg_jbuf_t *out, size_t *count){
	*count = 0;
	tbl_iter_t it;
	lg_err_t r = tbl_iter_open(txn, &it, LG_GRAPH_TBL_FLOW, NULL, 0);
	if(r)
		return r;
	void *key, *data;
	size_t kn, dn;
	while(!r && tbl_iter_next(&it, &key, &kn, &data, &dn)){
		flow_t f;
		if((r = flow_decode(txn, &f, key, kn, data, dn)))
			break;
		lg_jbuf_byte(out, JSB_ARR);
		lg_w_str(out, "f", 1);
		lg_w_str(out, f.name, strlen(f.name));
		lg_jbuf_byte(out, JSB_OBJ);
		lg_w_key(out, "query");
		lg_w_str(out, f.query, f.h.qlen);
		lg_w_key(out, "filter");
		lg_w_str(out, f.filter, f.h.flen);
		lg_w_key(out, "limit");
		lg_w_u64(out, f.h.limit);
		lg_w_key(out, "timeout_ms");
		lg_w_u64(out, f.h.timeout_ms);
		lg_w_key(out, "enabled");
		lg_jbuf_byte(out, f.h.enabled ? JSB_TRUE : JSB_FALSE);
		lg_w_key(out, "autotask");
		lg_jbuf_byte(out, f.h.autotask ? JSB_TRUE : JSB_FALSE);
		lg_w_key(out, "current");
		lg_jbuf_byte(out, f.h.current ? JSB_TRUE : JSB_FALSE);
		lg_w_key(out, "pos");
		lg_w_u64(out, f.h.pos);
		lg_w_key(out, "start");
		lg_w_u64(out, f.h.start);
		lg_w_key(out, "rev");
		lg_w_u64(out, f.h.rev);
		lg_jbuf_byte(out, JSB_OBJ_END);
		lg_jbuf_byte(out, JSB_ARR_END);
		flow_free(&f);
		(*count)++;
	}
	tbl_iter_close(&it);
	return r ? r : lg_graph_txn_error(txn) ? lg_graph_txn_error(txn) : out->err ? LG_E_NOMEM : LG_OK;
}

lg_err_t lg_queue_dump(lg_graph_txn_t txn, const uint8_t *after, size_t alen, size_t limit, lg_jbuf_t *out, size_t *count,
                  uint8_t last[LG_QUEUE_KEY_MAX], size_t *llen, int *more){
	*count = 0;
	*more = 0;
	tbl_iter_t it;
	lg_err_t r = tbl_iter_open(txn, &it, LG_GRAPH_TBL_QUEUE, NULL, 0);
	if(r)
		return r;
	if(alen)
		tbl_iter_seek(&it, after, alen);
	void *key, *data;
	size_t kn, dn;
	while(!r && tbl_iter_next(&it, &key, &kn, &data, &dn)){
		if(alen && kn == alen && !memcmp(key, after, kn))
			continue;
		uint32_t aid;
		uint64_t fid, seq, *ids = NULL;
		size_t used, nids = 0;
		lg_txnid_t pos;
		if(!flow_key_get(key, kn, &aid, &fid, &used) || !queue_seq(key, kn, used, &seq) || (r = queue_get(data, dn, &pos, &ids, &nids))){
			r = r ? r : LG_E_CORRUPT;
			break;
		}
		if(*count == limit){
			free(ids);
			*more = 1;
			break;
		}
		size_t fl;
		uint8_t fk[FKEY_MAX];
		size_t fkl = flow_key(aid, fid, fk);
		flow_t f;
		void *fd = tget(txn, LG_GRAPH_TBL_FLOW, fk, fkl, &fl);
		if(!fd || (r = flow_decode(txn, &f, fk, fkl, fd, fl))){
			r = r ? r : sterr(txn, LG_E_CORRUPT); // buffered records of a flow that is not there
			free(ids);
			break;
		}
		memcpy(last, key, kn);
		*llen = kn;
		lg_jbuf_byte(out, JSB_ARR);
		lg_w_str(out, "q", 1);
		lg_w_str(out, f.name, strlen(f.name));
		lg_w_str(out, f.query, f.h.qlen);
		lg_jbuf_byte(out, JSB_ARR);
		for(size_t i = 0; i < nids; i++)
			lg_w_u64(out, ids[i]);
		free(ids);
		lg_jbuf_byte(out, JSB_ARR_END);
		lg_w_u64(out, pos);
		lg_jbuf_byte(out, JSB_ARR_END);
		flow_free(&f);
		(*count)++;
	}
	tbl_iter_close(&it);
	return r ? r : lg_graph_txn_error(txn) ? lg_graph_txn_error(txn) : out->err ? LG_E_NOMEM : LG_OK;
}

lg_err_t num_i64(const uint8_t *v, size_t n, int64_t *out){
	if(n < 2 || n > 24 || v[0] != JSB_NUM)
		return LG_E_BAD_ARG;
	char t[24];
	memcpy(t, v + 1, n - 1);
	t[n - 1] = 0;
	char *end;
	errno = 0;
	long long x = strtoll(t, &end, 10);
	if(*end || errno)
		return LG_E_BAD_ARG;
	*out = x;
	return LG_OK;
}

lg_err_t num_u64(const uint8_t *v, size_t n, uint64_t *out, uint64_t max){
	int64_t x;
	if(num_i64(v, n, &x) || x < 0 || (uint64_t)x > max)
		return LG_E_BAD_ARG;
	*out = (uint64_t)x;
	return LG_OK;
}

lg_err_t lg_flow_restore(lg_graph_txn_t txn, const char *name, size_t nlen, const uint8_t *obj, size_t on){
	if(!nlen || nlen > NAME_MAX_LEN || memchr(name, 0, nlen) || on < 2 || obj[0] != JSB_OBJ)
		return LG_E_BAD_ARG;
	flow_hdr_t h = { .pos = 0, .limit = LG_FLOW_LIMIT_DEFAULT, .enabled = 2, .autotask = 1 };
	char *query = NULL, *filter = NULL;
	lg_err_t err = LG_OK;
	int seen = 0;
	lg_jw_t w = { obj + 1, obj + on, NULL };
	const uint8_t *key, *v;
	size_t kn, vn;
	int m;
	uint64_t x = 0;
	while(!err && (m = lg_jw_member(&w, &key, &kn, &v, &vn)) > 0){
		if(KEY_IS(key, kn, "query")){
			err = str_copy(v, vn, &query);
			seen |= 1;
		}else if(KEY_IS(key, kn, "filter")){
			err = str_copy(v, vn, &filter);
		}else if(KEY_IS(key, kn, "limit")){
			err = num_u64(v, vn, &x, LG_FLOW_LIMIT_MAX);
			h.limit = (uint32_t)x;
		}else if(KEY_IS(key, kn, "timeout_ms")){
			err = num_u64(v, vn, &x, TIMEOUT_MS_MAX);
			h.timeout_ms = (uint32_t)x;
		}else if(KEY_IS(key, kn, "enabled")){
			err = bool_val(v, &h.enabled);
		}else if(KEY_IS(key, kn, "autotask")){
			err = bool_val(v, &h.autotask);
		}else if(KEY_IS(key, kn, "current")){
			err = bool_val(v, &h.current);
		}else if(KEY_IS(key, kn, "start")){
			err = num_u64(v, vn, &x, UINT64_MAX >> 1);
			h.start = x;
		}else if(KEY_IS(key, kn, "rev")){
			err = num_u64(v, vn, &x, UINT64_MAX >> 1);
			h.rev = x;
		}else if(KEY_IS(key, kn, "pos")){
			err = num_u64(v, vn, &x, UINT64_MAX >> 1);
			h.pos = x;
		}else{
			err = LG_E_BAD_ARG;
		}
	}
	if(!err && (m < 0 || !(seen & 1) || h.enabled > 1 || h.pos < 1 || h.pos > lg_graph_txn_count(txn) + 1 || h.start < 1 || h.start > lg_graph_txn_count(txn) + 1 || h.rev > lg_graph_txn_count(txn) || h.limit < 1))
		err = LG_E_BAD_ARG;
	if(!err){
		lg_ql_t *lq = NULL;
		err = compile_flow(txn, query, filter && *filter ? filter : NULL, &lq);
		lg_ql_free(lq);
	}
	if(!err){
		flows_t fs;
		uint32_t aid;
		if(!(err = adapter_find(txn, name, nlen, &aid)) && !(err = flows_load(txn, aid, &fs))){
			if(flows_find_n(&fs, query, strlen(query)) || (h.current && flows_current(&fs))){
				err = LG_E_BAD_ARG; // duplicate flow, or a second current one
			}else{
				h.fid = flows_next_fid(&fs);
				if(!aid)
					err = adapter_make(txn, name, nlen, &aid);
				if(!err)
					err = flow_put(txn, aid, &h, query, filter ? filter : "");
			}
			flows_free(&fs);
		}
	}
	free(query);
	free(filter);
	return err ? err : lg_graph_txn_error(txn);
}

lg_err_t lg_queue_restore(lg_graph_txn_t txn, const char *name, size_t nlen, const char *query, size_t qn, const uint8_t *arr, size_t an,
                          lg_txnid_t pos, uint64_t end){
	if(!nlen || nlen > NAME_MAX_LEN || memchr(name, 0, nlen) || an < 2 || arr[0] != JSB_ARR || pos < 1 || pos > lg_graph_txn_count(txn) + 1)
		return LG_E_BAD_ARG;
	uint64_t *ids = NULL;
	size_t n = 0, cap = 0;
	lg_err_t err = LG_OK;
	lg_jw_t a = { arr + 1, arr + an, NULL };
	while(!err && a.p < a.end && *a.p != JSB_ARR_END){
		const uint8_t *e;
		size_t en;
		uint64_t x = 0;
		if(!lg_jw_value(&a, &e, &en)){
			err = LG_E_BAD_ARG;
			break;
		}
		if((err = num_u64(e, en, &x, UINT64_MAX >> 1)))
			break;
		if(x < 1 || x >= end){
			err = LG_E_BAD_ARG;
			break;
		}
		uint64_t *y = lg_grow(ids, &cap, n + 1, sizeof *y, 8);
		if(!y){
			err = LG_E_NOMEM;
			break;
		}
		ids = y;
		ids[n++] = x;
	}
	if(!err && !n)
		err = LG_E_BAD_ARG;
	if(!err){
		flows_t fs;
		uint32_t aid;
		if(!(err = adapter_find(txn, name, nlen, &aid)) && !(err = flows_load(txn, aid, &fs))){
			flow_t *f = flows_find_n(&fs, query, qn);
			if(!f){
				err = LG_E_BAD_ARG; // a queued record of a flow the document does not have
			}else if(!(err = compile_flow(txn, f->query, NULL, &f->lq))){
				// a claim packs buffered records with streamed ones, so each is as wide as the query keeps
				err = n == lg_ql_nkeep(f->lq) ? queue_push(txn, f, ids, n, pos) : LG_E_BAD_ARG;
				if(!err)
					err = flow_put(txn, f->aid, &f->h, f->query, f->filter);
			}
			flows_free(&fs);
		}
	}
	free(ids);
	return err ? err : lg_graph_txn_error(txn);
}
