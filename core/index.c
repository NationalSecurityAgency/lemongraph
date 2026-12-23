#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/types.h>
#include <unistd.h>

#include "db.h"
#include "db_ns.h"
#include "hash.h"
#include "lg_ctx_int.h"
#include "lg_error_int.h"
#include "flow_int.h"
#include "job.h"
#include "index.h"
#include "vint.h"
#include "ingest.h"
#include "jwalk.h"

#define INDEX_NAME LG_INDEX_FILE
#define ROW_VER 8 /* a row: this byte, then varints (created, modified, flags, priority, size, adapters block length), the adapters block, the access block */
#define RR_NAME_MAX LG_TP_NAME_MAX
#define PEND_MAX 8
#define BATCH 64 /* rows written per index txn by a full pass: the writer lock is held for one batch at a time */
#define BUILD_LOCK ".index.lock"

static const char META_KEY[] = "meta";
static const uint8_t META_VAL[] = { 'L', 'G', 'I', 'X', 7 }; /* followed by a complete flag */

/* jobs: one row per job, keyed by its packed id (JOB_KEY_LEN bytes), and nothing else. adapter: per-adapter rows, the claim
 * rotation and the throughput rings. info: the index's own rows, meta (format and complete flag), tot (totals) and sync. */
enum { T_JOBS, T_ADAPTER, T_INFO };
static dbi_t INFO[] = { { "jobs", 0, NULL }, { "adapter", 0, NULL }, { "info", 0, NULL } };
#define NDBI ((int)(sizeof INFO / sizeof *INFO))
#define JOB_KEY_LEN 16

struct lg_index {
	lg_t *lg;
	const lg_graph_opts_t *opts;
	struct db_t db;
	int is_open;
	int ready; /* the index covers the directory (its complete flag is set): readers may rely on it */
	struct { char name[RR_NAME_MAX + 1]; int kind; uint32_t n; } pend[PEND_MAX]; /* counts riding on the next row write */
	size_t npend;
};

typedef struct { lg_index_row_t row; lg_jbuf_t names, access; } ixent_t;

static int row_decode(const buffer_t *v, lg_index_row_t *row){
	const uint8_t *p = v->data, *end = p + v->size;
	uint64_t created, modified, flags, prio, size, alen;
	if(!v->size || *p++ != ROW_VER || !vint_get(&p, end, &created) || !vint_get(&p, end, &modified) || !vint_get(&p, end, &flags) ||
	   flags > 3 || !vint_get(&p, end, &prio) || prio > 255 || !vint_get(&p, end, &size) || !vint_get(&p, end, &alen) ||
	   alen > (size_t)(end - p))
		return 0;
	const size_t acclen = (size_t)(end - p) - alen;
	if((alen && p[alen - 1]) || (acclen && end[-1]))
		return 0;
	row->created = (int64_t)created;
	row->modified = (int64_t)modified;
	row->enabled = (flags & 1) != 0;
	row->paused = (flags & 2) != 0;
	row->priority = (int)prio;
	row->size = size;
	row->adapters = (const char *)p;
	row->alen = alen;
	row->access = (const char *)p + alen;
	row->acclen = acclen;
	return 1;
}

// an entry of the adapters block: the ready time and the active tasks (varints), the adapter and the query (each NUL terminated)

int lg_index_row_next(const lg_index_row_t *row, size_t *off, const char **adapter, const char **query, int64_t *ready, uint32_t *active){
	const uint8_t *p = (const uint8_t *)row->adapters + *off, *end = (const uint8_t *)row->adapters + row->alen;
	uint64_t rd;
	if(*off >= row->alen || !vint_get(&p, end, &rd) || rd > INT64_MAX || !vint_get32(&p, end, active) || p >= end)
		return 0;
	const char *a = (const char *)p;
	size_t an = strnlen(a, (size_t)(end - p));
	if(an + 1 >= (size_t)(end - p))
		return 0;
	const char *q = a + an + 1;
	size_t qn = strnlen(q, (size_t)(end - p) - an - 1);
	if(an + 1 + qn >= (size_t)(end - p))
		return 0;
	*ready = (int64_t)rd;
	*adapter = a;
	*query = q;
	*off = (size_t)((const uint8_t *)q + qn + 1 - (const uint8_t *)row->adapters);
	return 1;
}

int lg_index_row_access_next(const lg_index_row_t *row, size_t *off, const char **user, const char **role){
	if(*off >= row->acclen)
		return 0;
	const char *u = row->access + *off;
	const size_t un = strnlen(u, row->acclen - *off);
	if(*off + un + 1 >= row->acclen)
		return 0;
	const char *r = u + un + 1;
	const size_t rn = strnlen(r, row->acclen - *off - un - 1);
	*user = u;
	*role = r;
	*off += un + 1 + rn + 1;
	return 1;
}

// the rule of lg_graph_access, on the row
int lg_index_row_may_open(const lg_index_row_t *row, const lg_creds_t *creds){
	if(!creds || !creds->user)
		return 1;
	const char *u, *r;
	for(size_t off = 0; lg_index_row_access_next(row, &off, &u, &r);){
		if(strlen(u) != creds->ulen || memcmp(u, creds->user, creds->ulen))
			continue;
		if(!creds->nroles)
			return 1;
		const size_t rn = strlen(r);
		for(size_t i = 0; i < creds->nroles; i++)
			if(creds->rlens[i] == rn && !memcmp(creds->roles[i], r, rn))
				return 1;
	}
	return 0;
}

int lg_index_row_has_query(const lg_index_row_t *row, const char *adapter, const char *query, int64_t now){
	const char *a, *q;
	int64_t ready;
	uint32_t active;
	for(size_t off = 0; lg_index_row_next(row, &off, &a, &q, &ready, &active);)
		if(ready <= now && !strcmp(a, adapter) && !strcmp(q, query))
			return 1;
	return 0;
}

// a file the index cannot use as it is (garbage, truncated, another version): worth deleting and rebuilding. Permission, space,
// memory and I/O failures are not: removing the file would not help and might lose a good index.
static int is_corruption(lg_err_t e){
	return e == LG_E_CORRUPT || e == LG_E_VERSION || e == LG_E_INTERNAL || e == LG_E_BAD_ARG;
}

// ---- row writes ----

// runs fn in a write txn on the index, growing the (tiny) map as needed
typedef lg_err_t (*row_fn_t)(struct txn_t *, void *);

static lg_err_t write_txn(lg_index_t *ix, row_fn_t fn, void *ud){
	lg_err_t r;
	for(int tries = 0;;){
		struct txn_t t;
		if((r = lg_err_from_raw(db_txn_init(&t, &ix->db, NULL, 0))))
			return r;
		r = fn(&t, ud);
		if(r)
			txn_abort(&t);
		else
			r = lg_err_from_raw(txn_commit(&t));
		if(r != LG_E_AGAIN || (r = lg_err_grow(&ix->db, &tries)))
			break;
	}
	if(!r)
		lg_sync_note(ix->lg, LG_SYNC_DIRTY, LG_SYNC_INDEX_ID);
	return r;
}

// ---- running totals (tot, in the info table): jobs, enabled jobs and allocated bytes, kept in step with the rows in the same txn ----

static const char TOT_KEY[] = "tot";

static lg_err_t tot_read(struct txn_t *t, uint64_t v[3]){
	buffer_t k = { sizeof TOT_KEY - 1, (void *)TOT_KEY }, d;
	v[0] = v[1] = v[2] = 0;
	lg_err_t r = lg_err_from_raw(db_get(t, T_INFO, &k, &d));
	if(r == LG_E_NOT_FOUND)
		return LG_OK;
	const uint8_t *p = d.data, *end = p + d.size;
	if(!r && !(vint_get(&p, end, &v[0]) && vint_get(&p, end, &v[1]) && vint_get(&p, end, &v[2]) && p == end))
		v[0] = v[1] = v[2] = 0;
	return r;
}

static lg_err_t tot_write(struct txn_t *t, const uint64_t v[3]){
	uint8_t b[3 * VINT_MAX];
	size_t n = 0;
	for(int i = 0; i < 3; i++)
		n += vint_put(b + n, v[i]);
	buffer_t k = { sizeof TOT_KEY - 1, (void *)TOT_KEY }, d = { n, b };
	return lg_err_from_raw(db_put(t, T_INFO, &k, &d, 0));
}

static uint64_t sub_sat(uint64_t a, uint64_t b){ return a > b ? a - b : 0; }

// a row goes from `old` to `neu` (either may be NULL: absent)
static lg_err_t tot_adjust(struct txn_t *t, const lg_index_row_t *old, const lg_index_row_t *neu){
	uint64_t v[3];
	lg_err_t r = tot_read(t, v);
	if(r)
		return r;
	if(old){
		v[0] = sub_sat(v[0], 1);
		v[1] = sub_sat(v[1], old->enabled != 0);
		v[2] = sub_sat(v[2], old->size);
	}
	if(neu){
		v[0]++;
		v[1] += neu->enabled != 0;
		v[2] += neu->size;
	}
	return tot_write(t, v);
}

// ---- throughput counters: per adapter, a ring of per-minute and one of per-hour buckets (see index.h) ----

#define TP_PFX "t"
#define TP_PFX_LEN 1
#define TP_SLOT 3 /* stamp (bucket + 1; 0 = never used), claims, completions; stored as varints, every slot of both rings in turn */
#define TP_RING_MIN LG_TP_MINUTES
#define TP_RING_HOUR LG_TP_HOURS
#define TP_N ((TP_RING_MIN + TP_RING_HOUR) * TP_SLOT)
#define TP_STEP_MIN INT64_C(60000000)
#define TP_STEP_HOUR INT64_C(3600000000)

static uint32_t add_sat32(uint32_t a, uint32_t b){ return a > UINT32_MAX - b ? UINT32_MAX : a + b; }

// the adapter name at k + off; returns the key length
static size_t key_name(uint8_t *k, size_t off, const char *adapter){
	size_t n = strlen(adapter);
	memcpy(k + off, adapter, n);
	return off + n;
}

static size_t tp_key(uint8_t *k, const char *adapter){
	memcpy(k, TP_PFX, TP_PFX_LEN);
	return key_name(k, TP_PFX_LEN, adapter);
}

// a stored pair of rings into v; 0 when the bytes are not TP_N varints
static int tp_get(const buffer_t *d, uint32_t v[TP_N]){
	const uint8_t *p = d->data, *end = p + d->size;
	for(size_t i = 0; i < TP_N; i++)
		if(!vint_get32(&p, end, &v[i]))
			return 0;
	return p == end;
}

// bucket of now in a ring: the slot to use, reset when it still holds an older bucket
static void tp_bump(uint32_t *ring, size_t nslots, int64_t step, int64_t now, int kind, uint32_t n){
	int64_t b = now < 0 ? 0 : now / step;
	uint32_t *s = ring + (size_t)(b % (int64_t)nslots) * TP_SLOT;
	uint32_t stamp = (uint32_t)(b + 1);
	if(s[0] != stamp){
		s[0] = stamp;
		s[1] = s[2] = 0;
	}
	s[1 + kind] = add_sat32(s[1 + kind], n);
}

// the hour bucket of now
static int64_t tp_hour(int64_t now){
	return now < 0 ? 0 : now / TP_STEP_HOUR;
}

// whether a pair of rings counts anything in the hour ring's window ending at hour bucket cur (the minute ring lies inside
// it): a row that does not holds only expired buckets, the same as no row
static int tp_live(const uint32_t v[TP_N], int64_t cur){
	const uint32_t *ring = v + TP_RING_MIN * TP_SLOT;
	for(size_t i = 0; i < TP_RING_HOUR; i++){
		const int64_t b = (int64_t)ring[i * TP_SLOT] - 1;
		if(b >= 0 && b <= cur && cur - b < TP_RING_HOUR)
			return 1;
	}
	return 0;
}

/* Deletes the counter row after the one at k (the first one when k's is the last) if it is not live (or not counters at
 * all). One row a write: the adapters that are still counting sweep out the ones that stopped, a neighbor at a time, so
 * the rows stay about as many as the adapters active in the last LG_TP_HOURS hours. */
static lg_err_t tp_sweep(struct txn_t *t, const buffer_t *k, int64_t cur){
	struct cursor_t c;
	lg_err_t r = lg_err_from_raw(txn_cursor_init(&c, t, T_ADAPTER));
	if(r)
		return r;
	buffer_t pk = *k, v;
	r = lg_err_from_raw(cursor_get(&c, &pk, &v, DB_SET_RANGE));
	if(!r)
		r = lg_err_from_raw(cursor_get(&c, &pk, &v, DB_NEXT));
	if(r == LG_E_NOT_FOUND || (!r && (pk.size <= TP_PFX_LEN || memcmp(pk.data, TP_PFX, TP_PFX_LEN)))){
		pk = (buffer_t){ TP_PFX_LEN, (void *)TP_PFX };
		r = lg_err_from_raw(cursor_get(&c, &pk, &v, DB_SET_RANGE));
	}
	uint32_t vals[TP_N];
	if(!r && pk.size > TP_PFX_LEN && !memcmp(pk.data, TP_PFX, TP_PFX_LEN) &&
	   (pk.size != k->size || memcmp(pk.data, k->data, k->size)) && (!tp_get(&v, vals) || !tp_live(vals, cur)))
		r = lg_err_from_raw(cursor_del(&c, 0));
	cursor_close(&c);
	return r == LG_E_NOT_FOUND ? LG_OK : r;
}

static lg_err_t tp_add(struct txn_t *t, const char *adapter, int64_t now, int kind, uint32_t n){
	size_t al = strlen(adapter);
	if(!al || al > RR_NAME_MAX || !n)
		return LG_OK;
	uint8_t kb[TP_PFX_LEN + RR_NAME_MAX], enc[TP_N * 5];
	uint32_t val[TP_N];
	buffer_t k = { tp_key(kb, adapter), kb }, d;
	lg_err_t r = lg_err_from_raw(db_get(t, T_ADAPTER, &k, &d));
	if(r && r != LG_E_NOT_FOUND)
		return r;
	if(r || !tp_get(&d, val))
		memset(val, 0, sizeof val);
	tp_bump(val, TP_RING_MIN, TP_STEP_MIN, now, kind, n);
	tp_bump(val + TP_RING_MIN * TP_SLOT, TP_RING_HOUR, TP_STEP_HOUR, now, kind, n);
	size_t en = 0;
	for(size_t i = 0; i < TP_N; i++)
		en += vint_put(enc + en, val[i]);
	d = (buffer_t){ en, enc };
	r = lg_err_from_raw(db_put(t, T_ADAPTER, &k, &d, 0));
	return r ? r : tp_sweep(t, &k, tp_hour(now));
}

lg_err_t lg_index_pend(lg_index_t *ix, const char *adapter, int kind, uint32_t n){
	if(!n || !*adapter || strlen(adapter) > RR_NAME_MAX)
		return LG_OK;
	for(size_t i = 0; i < ix->npend; i++)
		if(ix->pend[i].kind == kind && !strcmp(ix->pend[i].name, adapter)){
			ix->pend[i].n = add_sat32(ix->pend[i].n, n);
			return LG_OK;
		}
	if(ix->npend == PEND_MAX)
		return LG_E_FULL; // best effort: this count is dropped
	snprintf(ix->pend[ix->npend].name, sizeof ix->pend[0].name, "%s", adapter);
	ix->pend[ix->npend].kind = kind;
	ix->pend[ix->npend++].n = n;
	return LG_OK;
}

// ---- per-adapter job queues: lg-lite's priority queue of the jobs that may have work for an adapter ----

/*
 * For each adapter with work in a running job (enabled, not paused), a key in the adapter table: QUEUE_PFX, the adapter, a
 * NUL, 255 - the job's priority, the packed job id; its value is the soonest ready time of the adapter's work there (a
 * varint). An adapter's keys come highest priority first and in job order within a level, so a claim reads only the jobs
 * that may have work for it, never the rest. They follow the job's row: written and removed with it (queue_sync).
 */
#define QUEUE_PFX 'q'
#define QUEUE_KEY_MAX (1 + LG_ADAPTER_NAME_MAX + 1 + 1 + JOB_KEY_LEN)

static size_t queue_key(uint8_t *k, const char *adapter, int priority, const uint8_t *job){
	size_t n = strlen(adapter);
	k[0] = QUEUE_PFX;
	memcpy(k + 1, adapter, n);
	k[1 + n] = 0;
	k[2 + n] = (uint8_t)(255 - priority);
	memcpy(k + 3 + n, job, JOB_KEY_LEN);
	return 3 + n + JOB_KEY_LEN;
}

// writes (put) or removes (!put) the queue keys of a row
static lg_err_t queue_keys(struct txn_t *t, const uint8_t *job, const lg_index_row_t *row, int put){
	if(!row->enabled || row->paused)
		return LG_OK;
	const char *a, *q;
	int64_t ready;
	uint32_t active;
	lg_err_t r = LG_OK;
	for(size_t off = 0, prev; !r && (prev = off, lg_index_row_next(row, &off, &a, &q, &ready, &active));){
		const char *a2, *q2;
		int64_t rd2;
		int seen = 0;
		for(size_t o2 = 0; !seen && o2 < prev && lg_index_row_next(row, &o2, &a2, &q2, &rd2, &active);)
			seen = !strcmp(a, a2);
		if(seen || strlen(a) > LG_ADAPTER_NAME_MAX)
			continue; // one key per adapter: the first entry of it does the work
		for(size_t o2 = off; lg_index_row_next(row, &o2, &a2, &q2, &rd2, &active);)
			if(!strcmp(a, a2) && rd2 < ready)
				ready = rd2;
		uint8_t kb[QUEUE_KEY_MAX], vb[VINT_MAX];
		buffer_t k = { queue_key(kb, a, row->priority, job), kb }, v = { vint_put(vb, (uint64_t)ready), vb };
		if(put)
			r = lg_err_from_raw(db_put(t, T_ADAPTER, &k, &v, 0));
		else if((r = lg_err_from_raw(db_del(t, T_ADAPTER, &k, NULL))) == LG_E_NOT_FOUND)
			r = LG_OK;
	}
	return r;
}

// the queue keys follow the row from old (NULL: none) to neu (NULL: dropped)
static lg_err_t queue_sync(struct txn_t *t, const uint8_t *job, const lg_index_row_t *old, const lg_index_row_t *neu){
	lg_err_t r = old ? queue_keys(t, job, old, 0) : LG_OK;
	return !r && neu ? queue_keys(t, job, neu, 1) : r;
}

// removes every queue key of the job, whatever adapter: for a row that cannot be decoded, which cannot say which it had
static lg_err_t queue_purge(struct txn_t *t, const uint8_t *job){
	struct cursor_t c;
	lg_err_t r = lg_err_from_raw(txn_cursor_init(&c, t, T_ADAPTER));
	if(r)
		return r;
	uint8_t pfx = QUEUE_PFX;
	buffer_t k = { 1, &pfx }, v;
	for(db_cursor_op op = DB_SET_RANGE; !(r = lg_err_from_raw(cursor_get(&c, &k, &v, op))); op = DB_NEXT){
		const uint8_t *kp = k.data;
		if(!k.size || kp[0] != QUEUE_PFX)
			break;
		if(k.size >= 3 + JOB_KEY_LEN && !kp[k.size - JOB_KEY_LEN - 2] && !memcmp(kp + k.size - JOB_KEY_LEN, job, JOB_KEY_LEN) &&
		   (r = lg_err_from_raw(cursor_del(&c, 0))))
			break;
	}
	cursor_close(&c);
	return r == LG_E_NOT_FOUND ? LG_OK : r;
}

typedef struct { const char *id; const uint8_t *val; size_t vlen; int force; lg_index_t *ix; int64_t now; } upsert_t;

static lg_err_t do_upsert(struct txn_t *t, void *ud){
	const upsert_t *u = ud;
	for(size_t i = 0; i < u->ix->npend; i++){
		lg_err_t r = tp_add(t, u->ix->pend[i].name, u->now, u->ix->pend[i].kind, u->ix->pend[i].n);
		if(r)
			return r;
	}
	uint8_t kb[JOB_KEY_LEN];
	if(lg_job_id_pack(u->id, kb))
		return LG_E_BAD_ARG;
	buffer_t key = { JOB_KEY_LEN, kb }, cur;
	lg_index_row_t old, neu;
	int have_old = 0, cur_found = 0;
	lg_err_t r = lg_err_from_raw(db_get(t, T_JOBS, &key, &cur));
	if(!r){
		cur_found = 1;
		have_old = row_decode(&cur, &old); // an undecodable row was never counted: scan_totals skips it
		if(have_old && !u->force && row_decode(&(buffer_t){ u->vlen, (void *)u->val }, &neu) && neu.modified < old.modified)
			return LG_OK; // monotonic: keep the newer row
		if(have_old && !u->force && !u->ix->npend && cur.size == u->vlen && !memcmp(cur.data, u->val, u->vlen))
			return LG_OK; // unchanged: no write, so the index's change stamp (see lg_index_stamp) holds still
	}else if(r != LG_E_NOT_FOUND){
		return r;
	}
	buffer_t val = { u->vlen, (void *)u->val };
	if(!row_decode(&val, &neu))
		return LG_E_INTERNAL; // make_upsert built it
	if(cur_found && !have_old && (r = queue_purge(t, kb)))
		return r;
	if((r = tot_adjust(t, have_old ? &old : NULL, &neu)) || (r = queue_sync(t, kb, have_old ? &old : NULL, &neu)))
		return r;
	return lg_err_from_raw(db_put(t, T_JOBS, &key, &val, 0));
}

static lg_err_t do_drop(struct txn_t *t, void *ud){
	uint8_t kb[JOB_KEY_LEN];
	if(lg_job_id_pack(ud, kb))
		return LG_E_BAD_ARG;
	buffer_t key = { JOB_KEY_LEN, kb }, cur;
	lg_err_t r = lg_err_from_raw(db_get(t, T_JOBS, &key, &cur));
	if(r == LG_E_NOT_FOUND)
		return LG_OK;
	if(r)
		return r;
	lg_index_row_t old;
	if(row_decode(&cur, &old) ? (r = tot_adjust(t, &old, NULL)) || (r = queue_sync(t, kb, &old, NULL)) : (r = queue_purge(t, kb)))
		return r;
	r = lg_err_from_raw(db_del(t, T_JOBS, &key, NULL));
	return r == LG_E_NOT_FOUND ? LG_OK : r;
}

lg_err_t lg_index_drop(lg_index_t *ix, const char *id){
	char canon[LG_JOB_ID_MAX + 1];
	lg_err_t e = lg_job_id_normalize(id, canon);
	if(e)
		return e;
	return write_txn(ix, do_drop, canon);
}

// ---- reading a job into a row ----

static lg_err_t add_names(lg_graph_txn_t txn, lg_jbuf_t *b){
	lg_work_t *w;
	lg_err_t r = lg_work_open(txn, &w);
	const char *adapter, *query;
	int64_t ready;
	uint32_t active;
	while(!r && lg_work_next(w, &adapter, &query, &ready, &active)){
		uint8_t t[2 * VINT_MAX];
		size_t tn = vint_put(t, (uint64_t)(ready < 0 ? 0 : ready));
		tn += vint_put(t + tn, active);
		lg_jbuf_add(b, t, tn);
		lg_jbuf_add(b, adapter, strlen(adapter) + 1);
		lg_jbuf_add(b, query, strlen(query) + 1);
	}
	lg_work_close(w);
	return r ? r : b->err ? LG_E_NOMEM : LG_OK;
}

// no txn of this thread may be active on g
static lg_err_t entry_of(lg_graph_t g, ixent_t *e){
	memset(e, 0, sizeof *e);
	lg_err_t r = lg_graph_times(g, &e->row.created, &e->row.modified);
	if(r)
		return r;
	size_t size;
	e->row.size = lg_graph_size(g, &size) ? 0 : size;
	lg_graph_txn_t txn;
	if((r = lg_graph_txn_begin(g, NULL, LG_RDONLY, &txn)))
		return r;
	lg_job_settings_t js;
	r = lg_job_settings_get(txn, &js);
	if(!r){
		e->row.enabled = js.enabled;
		e->row.paused = js.paused;
		e->row.priority = (int)js.priority;
	}
	if(!r)
		r = add_names(txn, &e->names);
	if(!r)
		r = lg_job_access_flat(txn, &e->access);
	if(!r && lg_graph_txn_error(txn))
		r = lg_graph_txn_error(txn);
	lg_graph_txn_abort(txn);
	if(!r && (e->names.err || e->access.err))
		r = LG_E_NOMEM;
	return r;
}

// the row of an entry as an upsert; u->val is malloc'd, the caller frees it. u->id must outlive u
static lg_err_t make_upsert(lg_index_t *ix, const char *id, const ixent_t *e, int force, upsert_t *u){
	uint8_t *val = malloc(1 + 6 * VINT_MAX + e->names.n + e->access.n);
	if(!val)
		return LG_E_NOMEM;
	size_t vlen = 0;
	val[vlen++] = ROW_VER;
	vlen += vint_put(val + vlen, (uint64_t)e->row.created);
	vlen += vint_put(val + vlen, (uint64_t)e->row.modified);
	vlen += vint_put(val + vlen, (uint64_t)((e->row.enabled ? 1 : 0) | (e->row.paused ? 2 : 0)));
	vlen += vint_put(val + vlen, (uint64_t)e->row.priority);
	vlen += vint_put(val + vlen, e->row.size);
	vlen += vint_put(val + vlen, e->names.n);
	if(e->names.n)
		memcpy(val + vlen, e->names.p, e->names.n);
	vlen += e->names.n;
	if(e->access.n)
		memcpy(val + vlen, e->access.p, e->access.n);
	vlen += e->access.n;
	*u = (upsert_t){ id, val, vlen, force, ix, lg_now(ix->lg) };
	return LG_OK;
}

static lg_err_t put_entry(lg_index_t *ix, const char *id, ixent_t *e, int force){
	upsert_t u;
	lg_err_t r = make_upsert(ix, id, e, force, &u);
	if(r)
		return r;
	r = write_txn(ix, do_upsert, &u);
	ix->npend = 0;
	free((void *)u.val);
	return r;
}

lg_err_t lg_index_note_graph(lg_index_t *ix, const char *id, lg_graph_t g, int force){
	char canon[LG_JOB_ID_MAX + 1];
	lg_err_t r = lg_job_id_normalize(id, canon);
	if(r)
		return r;
	ixent_t e;
	r = entry_of(g, &e);
	if(!r)
		r = put_entry(ix, canon, &e, force);
	ix->npend = 0;
	free(e.names.p);
	free(e.access.p);
	return r;
}

lg_err_t lg_index_note(lg_index_t *ix, const char *id){
	lg_graph_t g;
	lg_err_t r = lg_job_open(ix->lg, id, LG_RDONLY, ix->opts, NULL, &g);
	if(r == LG_E_NOT_FOUND)
		return lg_index_drop(ix, id);
	if(r)
		return r;
	r = lg_index_note_graph(ix, id, g, 0);
	lg_graph_close(g);
	return r;
}

// ---- sync ----

typedef struct { char (*id)[LG_JOB_ID_MAX + 1]; size_t n, cap; } ids_t;

static lg_err_t add_id(const char *id, ids_t *s){
	if(s->n == s->cap){
		size_t cap = s->cap ? s->cap * 2 : 256;
		void *x = realloc(s->id, cap * sizeof *s->id);
		if(!x)
			return LG_E_NOMEM;
		s->id = x;
		s->cap = cap;
	}
	memcpy(s->id[s->n++], id, LG_JOB_ID_MAX + 1);
	return LG_OK;
}

static int has_id(const ids_t *s, const char *id){
	size_t lo = 0, hi = s->n;
	while(lo < hi){
		size_t mid = (lo + hi) / 2;
		int c = strcmp(s->id[mid], id);
		if(!c)
			return 1;
		if(c < 0)
			lo = mid + 1;
		else
			hi = mid;
	}
	return 0;
}

// every key of the jobs table is a packed id; anything else is skipped like an undecodable row
static int is_row_key(const buffer_t *k){
	return k->size == JOB_KEY_LEN;
}

// the next job row, from the first when `first`; LG_E_NOT_FOUND at the end
static lg_err_t row_next(struct cursor_t *c, int first, buffer_t *k, buffer_t *v){
	lg_err_t r;
	for(db_cursor_op op = first ? DB_FIRST : DB_NEXT; !(r = lg_err_from_raw(cursor_get(c, k, v, op))); op = DB_NEXT)
		if(is_row_key(k))
			break;
	return r;
}

static lg_err_t row_keys(struct txn_t *t, ids_t *out){
	struct cursor_t c;
	lg_err_t r = lg_err_from_raw(txn_cursor_init(&c, t, T_JOBS));
	if(r)
		return r;
	buffer_t k, v;
	for(r = row_next(&c, 1, &k, &v); !r; r = row_next(&c, 0, &k, &v)){
		char id[LG_JOB_ID_MAX + 1];
		lg_job_id_unpack(k.data, id);
		if((r = add_id(id, out)))
			break;
	}
	cursor_close(&c);
	return r == LG_E_NOT_FOUND ? LG_OK : r;
}

typedef struct { upsert_t u[BATCH]; size_t n; } batch_t;

static lg_err_t do_batch(struct txn_t *t, void *ud){
	const batch_t *b = ud;
	for(size_t i = 0; i < b->n; i++){
		lg_err_t r = do_upsert(t, (void *)&b->u[i]);
		if(r)
			return r;
	}
	return LG_OK;
}

static void batch_free(batch_t *b){
	for(size_t i = 0; i < b->n; i++)
		free((void *)b->u[i].val);
	b->n = 0;
}

// the rows of one batch go in as one write txn
static lg_err_t batch_flush(lg_index_t *ix, batch_t *b){
	lg_err_t r = b->n ? write_txn(ix, do_batch, b) : LG_OK;
	batch_free(b);
	return r;
}

typedef struct { char id[BATCH][LG_JOB_ID_MAX + 1]; size_t n; } drops_t;

static lg_err_t do_drops(struct txn_t *t, void *ud){
	drops_t *d = ud;
	for(size_t i = 0; i < d->n; i++){
		lg_err_t r = do_drop(t, d->id[i]);
		if(r)
			return r;
	}
	return LG_OK;
}

// *noted: rows written (every job on a full pass, only the missing ones otherwise); *dropped: rows whose file is gone.
// Jobs are read one at a time with no index txn open, and their rows are written BATCH to a txn.
static lg_err_t reconcile(lg_index_t *ix, int full, size_t *noted, size_t *dropped){
	ids_t files = { 0 }, rows = { 0 };
	lg_job_list_t *jl;
	lg_err_t r = lg_job_list_open(ix->lg, &jl);
	for(const char *id; !r && (id = lg_job_list_next(jl));)
		r = add_id(id, &files);
	lg_job_list_close(jl);
	if(!r){
		struct txn_t t;
		r = lg_err_from_raw(db_txn_init(&t, &ix->db, NULL, DB_RDONLY));
		if(!r){
			r = row_keys(&t, &rows);
			txn_abort(&t);
		}
	}
	batch_t *b = calloc(1, sizeof *b);
	drops_t *d = calloc(1, sizeof *d);
	if(!b || !d)
		r = LG_E_NOMEM;
	for(size_t i = 0; !r && i < files.n; i++){
		if(!full && has_id(&rows, files.id[i]))
			continue;
		lg_graph_t g;
		lg_err_t o = lg_job_open(ix->lg, files.id[i], LG_RDONLY, ix->opts, NULL, &g);
		if(o == LG_E_NOT_FOUND){
			if((o = lg_index_drop(ix, files.id[i])))
				r = o;
			continue;
		}
		if(o){
			lg_logf(ix->lg, LG_SUB_INDEX, LG_LOG_DEBUG, "job %s not indexed: %s", files.id[i], lg_err_name(o)); // requests skip it too
			continue;
		}
		ixent_t e;
		o = entry_of(g, &e);
		lg_graph_close(g);
		if(o && o != LG_E_NOMEM){
			lg_logf(ix->lg, LG_SUB_INDEX, LG_LOG_DEBUG, "job %s not indexed: %s", files.id[i], lg_err_name(o)); // one damaged job must not fail the pass for the rest
			free(e.names.p);
			free(e.access.p);
			continue;
		}
		if(!o)
			o = make_upsert(ix, files.id[i], &e, 0, &b->u[b->n]);
		free(e.names.p);
		free(e.access.p);
		if(o){
			r = o;
			continue;
		}
		++b->n;
		++*noted;
		if(b->n == BATCH)
			r = batch_flush(ix, b);
	}
	if(!r)
		r = batch_flush(ix, b);
	for(size_t i = 0; !r && i < rows.n; i++){
		if(has_id(&files, rows.id[i]))
			continue;
		if(lg_job_exists(ix->lg, rows.id[i]))
			continue; // published after the listing: the writer that made it owns the row
		memcpy(d->id[d->n++], rows.id[i], LG_JOB_ID_MAX + 1);
		++*dropped;
		if(d->n == BATCH){
			r = write_txn(ix, do_drops, d);
			d->n = 0;
		}
	}
	if(!r && d->n)
		r = write_txn(ix, do_drops, d);
	if(b)
		batch_free(b);
	free(b);
	free(d);
	free(files.id);
	free(rows.id);
	return r;
}

static const char SYNC_KEY[] = "sync";

static lg_err_t stamp_sync(struct txn_t *t, void *ud){
	uint8_t v[VINT_MAX];
	int64_t at = *(int64_t *)ud;
	buffer_t k = { sizeof SYNC_KEY - 1, (void *)SYNC_KEY }, d = { vint_put(v, (uint64_t)(at < 0 ? 0 : at)), v };
	return lg_err_from_raw(db_put(t, T_INFO, &k, &d, 0));
}

static lg_err_t stamp_now(lg_index_t *ix){
	int64_t now = lg_now(ix->lg);
	return write_txn(ix, stamp_sync, &now);
}

static lg_err_t scan_totals(struct txn_t *t, uint64_t v[3]){
	struct cursor_t c;
	v[0] = v[1] = v[2] = 0;
	lg_err_t r = lg_err_from_raw(txn_cursor_init(&c, t, T_JOBS));
	if(r)
		return r;
	buffer_t k, d;
	for(r = row_next(&c, 1, &k, &d); !r; r = row_next(&c, 0, &k, &d)){
		lg_index_row_t row;
		if(!row_decode(&d, &row))
			continue;
		v[0]++;
		v[1] += row.enabled != 0;
		v[2] += row.size;
	}
	cursor_close(&c);
	return r == LG_E_NOT_FOUND ? LG_OK : r;
}

static lg_err_t do_recount(struct txn_t *t, void *ud){
	(void)ud;
	uint64_t v[3];
	lg_err_t r = scan_totals(t, v);
	return r ? r : tot_write(t, v);
}

lg_err_t lg_index_sync(lg_index_t *ix){
	size_t noted = 0, dropped = 0;
	int64_t began = lg_mono(ix->lg);
	lg_err_t r = reconcile(ix, 1, &noted, &dropped);
	if(!r)
		r = write_txn(ix, do_recount, NULL); // the totals follow the rows; this is where they are made exact again
	if(r)
		lg_logf(ix->lg, LG_SUB_INDEX, LG_LOG_ERROR, "job index sync failed: %s", lg_err_name(r));
	else
		lg_logf(ix->lg, LG_SUB_INDEX, LG_LOG_INFO, "job index synced: %zu jobs, %zu stale rows dropped, %.1f ms", noted, dropped, (double)(lg_mono(ix->lg) - began) / 1000.0);
	return r ? r : stamp_now(ix);
}

lg_err_t lg_index_totals(lg_index_t *ix, lg_index_totals_t *out){
	struct txn_t t;
	uint64_t v[3];
	lg_err_t r = lg_err_from_raw(db_txn_init(&t, &ix->db, NULL, DB_RDONLY));
	if(r)
		return r;
	r = tot_read(&t, v);
	txn_abort(&t);
	*out = (lg_index_totals_t){ v[0], v[1], v[2] };
	return r;
}

lg_err_t lg_index_totals_scan(lg_index_t *ix, lg_index_totals_t *out){
	struct txn_t t;
	uint64_t v[3];
	lg_err_t r = lg_err_from_raw(db_txn_init(&t, &ix->db, NULL, DB_RDONLY));
	if(r)
		return r;
	r = scan_totals(&t, v);
	txn_abort(&t);
	*out = (lg_index_totals_t){ v[0], v[1], v[2] };
	return r;
}

lg_err_t lg_index_refresh(lg_index_t *ix, int64_t max_age_us){
	int64_t now = lg_now(ix->lg);
	if(max_age_us > 0){
		struct txn_t t;
		buffer_t k = { sizeof SYNC_KEY - 1, (void *)SYNC_KEY }, v;
		if(!db_txn_init(&t, &ix->db, NULL, DB_RDONLY)){
			lg_err_t r = lg_err_from_raw(db_get(&t, T_INFO, &k, &v));
			const uint8_t *p = v.data;
			uint64_t at = 0;
			int64_t last = !r && vint_get(&p, p + v.size, &at) && p == (const uint8_t *)v.data + v.size && at <= INT64_MAX ? (int64_t)at : 0;
			txn_abort(&t);
			if(!r && last <= now && now - last < max_age_us)
				return LG_OK;
		}
	}
	size_t noted = 0, dropped = 0;
	lg_err_t r = reconcile(ix, 0, &noted, &dropped);
	if(!r && (noted || dropped))
		lg_logf(ix->lg, LG_SUB_INDEX, LG_LOG_INFO, "job index refreshed: %zu jobs added, %zu stale rows dropped", noted, dropped);
	return r ? r : stamp_now(ix);
}

// ---- open ----

static lg_err_t set_complete(struct txn_t *t, void *ud){
	uint8_t v[sizeof META_VAL + 1];
	memcpy(v, META_VAL, sizeof META_VAL);
	v[sizeof META_VAL] = *(int *)ud;
	buffer_t k = { sizeof META_KEY - 1, (void *)META_KEY }, d = { sizeof v, v };
	return lg_err_from_raw(db_put(t, T_INFO, &k, &d, 0));
}

// LG_OK and *complete when the file is a usable index. make_file writes the meta row before any process can open the file,
// so a file without one is from another layout: LG_E_VERSION, and it is replaced.
static lg_err_t check_meta(lg_index_t *ix, int *complete){
	struct txn_t t;
	buffer_t k = { sizeof META_KEY - 1, (void *)META_KEY }, v;
	lg_err_t r = lg_err_from_raw(db_txn_init(&t, &ix->db, NULL, DB_RDONLY));
	if(r)
		return r;
	r = lg_err_from_raw(db_get(&t, T_INFO, &k, &v));
	if(!r){
		if(v.size != sizeof META_VAL + 1 || memcmp(v.data, META_VAL, sizeof META_VAL))
			r = LG_E_VERSION;
		else
			*complete = ((const uint8_t *)v.data)[sizeof META_VAL] != 0;
	}
	txn_abort(&t);
	return r == LG_E_NOT_FOUND ? LG_E_VERSION : r;
}

// The index file, there for open_env to open: a missing one is made under a temporary name and linked into place, so no
// process ever opens a half-made file (an encrypted file is not readable until its salt is in, see db_init). If another
// process links its own first, that one stands. The temporary name is one the job directory's sweep clears if we die.
static lg_err_t make_file(lg_index_t *ix){
	if(db_ns_exists(ix->lg, INDEX_NAME))
		return LG_OK;
	uint8_t rnd[8];
	char tag[17], tmp[64], path[DB_NS_PATH_MAX];
	if(lg_random(rnd, sizeof rnd))
		return LG_E_INTERNAL;
	for(int i = 0; i < 8; i++)
		snprintf(tag + 2 * i, 3, "%02x", rnd[i]);
	snprintf(tmp, sizeof tmp, ".tmp.index.%s.db", tag);
	lg_err_t r = db_ns_path(ix->lg, tmp, path, sizeof path);
	if(r)
		return LG_E_BAD_ARG;
	struct db_t db;
	int raw = db_init(ix->lg, &db, path, O_RDWR | O_CREAT | O_EXCL, 0660, DB_NOSYNC | DB_NOMETASYNC, NDBI, INFO, (size_t)1 << 22, 0, 0);
	r = lg_err_from_raw(raw);
	if(!raw){
		struct txn_t t;
		int zero = 0;
		if(!(r = lg_err_from_raw(db_txn_init(&t, &db, NULL, 0)))){
			if((r = set_complete(&t, &zero)))
				txn_abort(&t);
			else
				r = lg_err_from_raw(txn_commit(&t));
		}
		db_close(&db);
		if(!r && LG_E_EXISTS == (r = db_ns_link(ix->lg, tmp, INDEX_NAME)))
			r = LG_OK;
	}
	db_ns_remove(ix->lg, tmp);
	return r;
}

// mdb_env_open was seen to fail with a spurious EINVAL on a healthy file (as in lg_graph_open, which says more): retry a few
// times before the caller takes it for a bad file, and say so
static lg_err_t open_env(lg_index_t *ix){
	lg_err_t r;
	char path[DB_NS_PATH_MAX];
	if(db_ns_path(ix->lg, INDEX_NAME, path, sizeof path))
		return LG_E_BAD_ARG;
	for(int attempts = 0; attempts < 5; attempts++){
		if(!(r = make_file(ix)))
			r = lg_err_from_raw(db_init(ix->lg, &ix->db, path, O_RDWR, 0660, DB_NOSYNC | DB_NOMETASYNC, NDBI, INFO, (size_t)1 << 22, 0, 0));
		if(r != LG_E_BAD_ARG && r != LG_E_NOT_FOUND) // not found: the file went between making it and opening it
			break;
		if(r == LG_E_BAD_ARG && attempts < 4)
			lg_logf(ix->lg, LG_SUB_INDEX, LG_LOG_WARN, "job index: EINVAL from the database, retrying (attempt %d)", attempts + 2);
	}
	ix->is_open = !r;
	return r;
}

// A full pass that ends with the complete flag set. It runs under the right to build, one process at a time, so a second
// one finds the index being built and scans instead of building it again. The lock goes with the process, however it
// ends. LG_E_BUSY when another process is building.
static lg_err_t build(lg_index_t *ix){
	int fd = -1;
	lg_err_t e = db_ns_lock(ix->lg, BUILD_LOCK, &fd);
	if(e)
		return e;
	int one = 1;
	lg_err_t r = lg_index_sync(ix);
	if(!r)
		r = write_txn(ix, set_complete, &one);
	if(!r)
		ix->ready = 1;
	db_ns_unlock(fd);
	return r;
}

// opens (or makes) the index file; ix->ready says whether it is complete. Never builds.
static lg_index_t *open_index(lg_t *lg, const lg_graph_opts_t *opts, lg_err_t *err){
	lg_index_t *ix = calloc(1, sizeof *ix);
	*err = LG_OK;
	if(!ix){
		*err = LG_E_NOMEM;
		return NULL;
	}
	ix->lg = lg;
	ix->opts = opts;
	if(!lg_get_dir(lg)){
		free(ix);
		*err = LG_E_BAD_ARG;
		return NULL;
	}
	int complete = 0;
	lg_err_t r = LG_OK;
	for(int attempt = 0; attempt < 2; attempt++){
		r = open_env(ix);
		if(!r)
			r = check_meta(ix, &complete);
		if(!r)
			break;
		if(ix->is_open){
			db_close(&ix->db);
			ix->is_open = 0;
		}
		if(!is_corruption(r))
			break;
		lg_logf(lg, LG_SUB_INDEX, LG_LOG_WARN, "job index unusable (%s), rebuilding", lg_err_name(r));
		db_ns_remove(lg, INDEX_NAME);
	}
	if(r){
		if(r != LG_E_CRYPTO) // the db layer has said why
			lg_logf(lg, LG_SUB_INDEX, LG_LOG_WARN, "job index unavailable (%s); requests scan the job directory instead", lg_err_name(r));
		free(ix);
		*err = r;
		return NULL;
	}
	ix->ready = complete;
	return ix;
}

lg_index_t *lg_index_open(lg_t *lg, const lg_graph_opts_t *opts){
	lg_err_t err;
	lg_index_t *ix = open_index(lg, opts, &err);
	if(ix && !ix->ready){
		lg_err_t r = build(ix);
		if(r && r != LG_E_BUSY){
			lg_index_close(ix);
			return NULL;
		}
	}
	return ix;
}

lg_err_t lg_index_stamp(lg_index_t *ix, uint64_t *stamp){
	return lg_err_from_raw(db_last_txn(&ix->db, stamp));
}

int lg_index_ready(lg_index_t *ix){
	if(!ix->ready){
		int complete = 0;
		if(LG_OK == check_meta(ix, &complete) && complete)
			ix->ready = 1;
	}
	return ix->ready;
}

lg_err_t lg_index_boot(lg_t *lg, const lg_graph_opts_t *opts){
	lg_err_t err;
	lg_index_t *ix = open_index(lg, opts, &err);
	if(!ix)
		return err;
	lg_err_t r = build(ix);
	lg_index_close(ix);
	return r;
}

lg_err_t lg_crypto_probe(lg_t *lg, const lg_graph_opts_t *opts){
	if(!lg_get_dir(lg))
		return lg_err_note(lg, LG_E_BAD_ARG, "no job directory");
	lg_err_t r = LG_OK;
	if(db_ns_exists(lg, INDEX_NAME)){
		lg_index_t *ix = open_index(lg, opts, &r);
		lg_index_close(ix);
		return r;
	}
	// No index yet, and opening one would create it in the wrong mode: look at a job instead
	lg_job_list_t *l;
	if((r = lg_job_list_open(lg, &l)))
		return r;
	const char *id = lg_job_list_next(l);
	if(id){
		lg_graph_t g;
		if(!(r = lg_job_open(lg, id, LG_RDONLY, opts, NULL, &g)))
			lg_graph_close(g);
	}
	lg_job_list_close(l);
	return r;
}

void lg_index_close(lg_index_t *ix){
	if(!ix)
		return;
	if(ix->is_open)
		db_close(&ix->db);
	free(ix);
}

// ---- select ----

struct lg_index_rows {
	struct txn_t t;
	struct cursor_t c;
	lg_err_t err;
	int done, started;
	char id[LG_JOB_ID_MAX + 1];
	lg_index_row_t row;
};

lg_err_t lg_index_rows_open(lg_index_t *ix, lg_index_rows_t **out){
	*out = NULL;
	lg_index_rows_t *it = calloc(1, sizeof *it);
	if(!it)
		return LG_E_NOMEM;
	lg_err_t r = lg_err_from_raw(db_txn_init(&it->t, &ix->db, NULL, DB_RDONLY));
	if(r){
		free(it);
		return r;
	}
	if((r = lg_err_from_raw(txn_cursor_init(&it->c, &it->t, T_JOBS)))){
		txn_abort(&it->t);
		free(it);
		return r;
	}
	*out = it;
	return LG_OK;
}

int lg_index_rows_next(lg_index_rows_t *it, const char **id, const lg_index_row_t **row){
	buffer_t k, v;
	while(!it->done){
		lg_err_t r = row_next(&it->c, !it->started, &k, &v);
		it->started = 1;
		if(r){
			it->done = 1;
			if(r != LG_E_NOT_FOUND){
				it->err = r;
				return -1;
			}
			return 0;
		}
		if(!row_decode(&v, &it->row))
			continue;
		lg_job_id_unpack(k.data, it->id);
		*id = it->id;
		*row = &it->row;
		return 1;
	}
	return 0;
}

lg_err_t lg_index_rows_error(const lg_index_rows_t *it){ return it->err; }

void lg_index_rows_close(lg_index_rows_t *it){
	if(!it)
		return;
	cursor_close(&it->c);
	txn_abort(&it->t);
	free(it);
}

struct lg_index_queue {
	struct txn_t t;
	struct cursor_t c;
	uint8_t pfx[2 + LG_ADAPTER_NAME_MAX];
	size_t pl;
	int want_row, started, done;
	lg_err_t err;
	char id[LG_JOB_ID_MAX + 1];
	lg_index_row_t row;
};

lg_err_t lg_index_queue_open(lg_index_t *ix, const char *adapter, int want_row, lg_index_queue_t **out){
	*out = NULL;
	size_t n = strlen(adapter);
	if(!n || n > LG_ADAPTER_NAME_MAX)
		return LG_E_BAD_ARG;
	lg_index_queue_t *it = calloc(1, sizeof *it);
	if(!it)
		return LG_E_NOMEM;
	it->pfx[0] = QUEUE_PFX;
	memcpy(it->pfx + 1, adapter, n);
	it->pfx[1 + n] = 0;
	it->pl = 2 + n;
	it->want_row = want_row;
	lg_err_t r = lg_err_from_raw(db_txn_init(&it->t, &ix->db, NULL, DB_RDONLY));
	if(r){
		free(it);
		return r;
	}
	if((r = lg_err_from_raw(txn_cursor_init(&it->c, &it->t, T_ADAPTER)))){
		txn_abort(&it->t);
		free(it);
		return r;
	}
	*out = it;
	return LG_OK;
}

int lg_index_queue_next(lg_index_queue_t *it, const char **id, int *priority, int64_t *ready, const lg_index_row_t **row){
	while(!it->done){
		buffer_t k = { it->pl, it->pfx }, v;
		lg_err_t r = lg_err_from_raw(cursor_get(&it->c, &k, &v, it->started ? DB_NEXT : DB_SET_RANGE));
		it->started = 1;
		if(r || k.size != it->pl + 1 + JOB_KEY_LEN || memcmp(k.data, it->pfx, it->pl)){
			if(!r && k.size >= it->pl && !memcmp(k.data, it->pfx, it->pl))
				continue; // not a key this code writes: skip it
			it->done = 1;
			if(r && r != LG_E_NOT_FOUND){
				it->err = r;
				return -1;
			}
			return 0;
		}
		const uint8_t *p = v.data, *kp = (const uint8_t *)k.data + it->pl;
		uint64_t rd;
		if(!vint_get(&p, p + v.size, &rd) || rd > INT64_MAX)
			continue;
		lg_job_id_unpack(kp + 1, it->id);
		if(it->want_row){
			buffer_t jk = { JOB_KEY_LEN, (void *)(kp + 1) }, jv;
			if(db_get(&it->t, T_JOBS, &jk, &jv) || !row_decode(&jv, &it->row))
				continue; // a key without its row: the row's next write puts it right
			*row = &it->row;
		}
		*id = it->id;
		*priority = 255 - kp[0];
		*ready = (int64_t)rd;
		return 1;
	}
	return 0;
}

lg_err_t lg_index_queue_error(const lg_index_queue_t *it){ return it->err; }

void lg_index_queue_close(lg_index_queue_t *it){
	if(!it)
		return;
	cursor_close(&it->c);
	txn_abort(&it->t);
	free(it);
}

// ---- claim rotation: the last job claimed per (adapter, priority), kept across processes ----

#define RR_PFX 'r'

static size_t rr_key(uint8_t *k, const char *adapter, int priority){
	k[0] = RR_PFX;
	k[1] = (uint8_t)priority;
	return key_name(k, 2, adapter);
}

lg_err_t lg_index_rr_get(lg_index_t *ix, const char *adapter, int priority, char *id){
	id[0] = 0;
	if(strlen(adapter) > RR_NAME_MAX)
		return LG_OK;
	uint8_t kb[2 + RR_NAME_MAX];
	buffer_t k = { rr_key(kb, adapter, priority), kb }, v;
	struct txn_t t;
	lg_err_t r = lg_err_from_raw(db_txn_init(&t, &ix->db, NULL, DB_RDONLY));
	if(r)
		return r;
	r = lg_err_from_raw(db_get(&t, T_ADAPTER, &k, &v));
	if(!r && v.size == JOB_KEY_LEN)
		lg_job_id_unpack(v.data, id);
	txn_abort(&t);
	return r == LG_E_NOT_FOUND ? LG_OK : r;
}

typedef struct { const char *adapter; int priority; const char *id; } rr_t;

static lg_err_t do_rr_set(struct txn_t *t, void *ud){
	const rr_t *x = ud;
	uint8_t kb[2 + RR_NAME_MAX], id[JOB_KEY_LEN];
	if(lg_job_id_pack(x->id, id))
		return LG_E_BAD_ARG;
	buffer_t k = { rr_key(kb, x->adapter, x->priority), kb }, v = { JOB_KEY_LEN, id };
	return lg_err_from_raw(db_put(t, T_ADAPTER, &k, &v, 0));
}

typedef struct { const char *adapter; int priority; const char *id; int64_t now; } claimed_t;

static lg_err_t do_claimed(struct txn_t *t, void *ud){
	const claimed_t *x = ud;
	lg_err_t r = do_rr_set(t, &(rr_t){ x->adapter, x->priority, x->id });
	return r ? r : tp_add(t, x->adapter, x->now, LG_TP_CLAIM, 1);
}

lg_err_t lg_index_claimed(lg_index_t *ix, const char *adapter, int priority, const char *id){
	if(strlen(adapter) > RR_NAME_MAX)
		return LG_OK;
	claimed_t x = { adapter, priority, id, lg_now(ix->lg) };
	return write_txn(ix, do_claimed, &x);
}

struct lg_index_tp {
	struct txn_t t;
	struct cursor_t c;
	lg_index_tp_win_t win;
	lg_index_tp_ad_t ad;
	const char *adapter; // NULL: all (it must outlive the walk)
	size_t nb, off;
	int64_t first, hour; // the window's first bucket; the hour bucket of now, for tp_live
	lg_err_t err;
	int done, started;
};

lg_err_t lg_index_tp_open(lg_index_t *ix, const char *adapter, int hourly, int64_t since_us, lg_index_tp_win_t *win, lg_index_tp_t **out){
	*out = NULL;
	memset(win, 0, sizeof *win);
	const size_t nb = hourly ? TP_RING_HOUR : TP_RING_MIN;
	const int64_t step = hourly ? TP_STEP_HOUR : TP_STEP_MIN;
	int64_t now = lg_now(ix->lg);
	int64_t cur = now < 0 ? 0 : now / step;
	int64_t first = cur - (int64_t)nb + 1;
	if(first < 0)
		first = 0;
	if(since_us > 0 && since_us / step > first)
		first = since_us / step;
	if(first > cur)
		first = cur;
	win->step_us = step;
	win->start_us = first * step;
	win->nbuckets = (size_t)(cur - first + 1);
	lg_index_tp_t *it = calloc(1, sizeof *it);
	if(!it)
		return LG_E_NOMEM;
	lg_err_t r = lg_err_from_raw(db_txn_init(&it->t, &ix->db, NULL, DB_RDONLY));
	if(r){
		free(it);
		return r;
	}
	if((r = lg_err_from_raw(txn_cursor_init(&it->c, &it->t, T_ADAPTER)))){
		txn_abort(&it->t);
		free(it);
		return r;
	}
	it->win = *win;
	it->adapter = adapter;
	it->nb = nb;
	it->off = hourly ? TP_RING_MIN * TP_SLOT : 0; /* in values */
	it->first = first;
	it->hour = tp_hour(now);
	*out = it;
	return LG_OK;
}

int lg_index_tp_next(lg_index_tp_t *it, const lg_index_tp_ad_t **ad){
	buffer_t k = { TP_PFX_LEN, (void *)TP_PFX }, v;
	while(!it->done){
		lg_err_t r = lg_err_from_raw(cursor_get(&it->c, &k, &v, it->started ? DB_NEXT : DB_SET_RANGE));
		it->started = 1;
		if(r || k.size < TP_PFX_LEN || memcmp(k.data, TP_PFX, TP_PFX_LEN)){
			it->done = 1;
			if(r && r != LG_E_NOT_FOUND){
				it->err = r;
				return -1;
			}
			return 0;
		}
		size_t nl = k.size - TP_PFX_LEN;
		uint32_t vals[TP_N];
		if(!nl || nl > RR_NAME_MAX || !tp_get(&v, vals) || !tp_live(vals, it->hour))
			continue;
		if(it->adapter && (strlen(it->adapter) != nl || memcmp(it->adapter, (const char *)k.data + TP_PFX_LEN, nl)))
			continue;
		lg_index_tp_ad_t *a = &it->ad;
		memset(a, 0, sizeof *a);
		memcpy(a->name, (const char *)k.data + TP_PFX_LEN, nl);
		a->name[nl] = 0;
		for(size_t i = 0; i < it->win.nbuckets; i++){
			int64_t b = it->first + (int64_t)i;
			const uint32_t *s = vals + it->off + (size_t)(b % (int64_t)it->nb) * TP_SLOT;
			if(s[0] != (uint32_t)(b + 1))
				continue;
			a->claims[i] = s[1];
			a->done[i] = s[2];
			a->claims_total += a->claims[i];
			a->done_total += a->done[i];
		}
		*ad = a;
		return 1;
	}
	return 0;
}

void lg_index_tp_rewind(lg_index_tp_t *it){
	if(!it->err)
		it->done = it->started = 0;
}

lg_err_t lg_index_tp_error(const lg_index_tp_t *it){ return it->err; }

void lg_index_tp_close(lg_index_tp_t *it){
	if(!it)
		return;
	cursor_close(&it->c);
	txn_abort(&it->t);
	free(it);
}

// ---- per-context cache ----

typedef struct {
	pid_t pid;
	uint64_t dev, ino;
	lg_index_t *ix;
} cache_t;

static void drop_handle(cache_t *c){
	if(!c->ix)
		return;
	if(c->pid == getpid())
		lg_index_close(c->ix);
	else
		free(c->ix); // a parent's handle: its mapping and locks are not ours to release
	c->ix = NULL;
}

static void cache_free(void *p){
	cache_t *c = p;
	drop_handle(c);
	free(c);
}

static lg_index_t *index_get(lg_t *lg, const lg_graph_opts_t *opts, int need_ready){
	if(!lg_get_dir(lg))
		return NULL;
	cache_t *c = lg_cache_get(lg);
	if(!c){
		if(!(c = calloc(1, sizeof *c)))
			return NULL;
		lg_cache_set(lg, c, cache_free);
	}
	uint64_t dev, ino;
	if(c->ix){
		// the file itself says whether this is still the index: a changed directory, a replaced or a removed file all differ
		int same = c->pid == getpid();
		if(same)
			same = !db_ns_ident(lg, INDEX_NAME, &dev, &ino) && dev == c->dev && ino == c->ino;
		if(!same)
			drop_handle(c);
	}
	if(!c->ix){
		if(!(c->ix = lg_index_open(lg, opts)))
			return NULL;
		c->pid = getpid();
		if(db_ns_ident(lg, INDEX_NAME, &c->dev, &c->ino)){
			drop_handle(c);
			return NULL;
		}
	}
	c->ix->opts = opts;
	if(!lg_index_ready(c->ix)) // another process is still building it: it can take row updates but not answer from them
		return need_ready ? NULL : c->ix;
	if(lg_index_refresh(c->ix, 5000000)){
		drop_handle(c);
		return NULL;
	}
	return c->ix;
}

lg_index_t *lg_index_get(lg_t *lg, const lg_graph_opts_t *opts){
	return index_get(lg, opts, 1);
}

lg_index_t *lg_index_get_for_update(lg_t *lg, const lg_graph_opts_t *opts){
	return index_get(lg, opts, 0);
}
