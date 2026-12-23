#define _GNU_SOURCE
#include <stdlib.h>
#include <string.h>

#include "flow_priv.h"
#include "delta.h"
#include "detail.h"
#include "job.h"
#include "names.h"
#include "regex.h"
#include "tbl.h"

STATIC_ASSERT(LG_INSTANCE_MAX <= LG_NAMES_MAX, "an instance string is kept in the names table");

int lg_instance_valid(const char *s){
	return lg_text_valid(s, strlen(s), LG_INSTANCE_MAX);
}

/* ---------------------------------------------------------------- reports */

/*
 * The audit trail: one row per result a task was given (lg_task_post_tally, lg_task_finish; a keepalive, which has no
 * graph data and no details and keeps the state, is no result, nor is a touch), written in the same
 * transaction as the result, so it is there exactly when the result is. Keyed by a job-wide sequence (a varint,
 * ascending from 1), which rises with the time and the txn position of its rows: a row is found by time or by position
 * with a bisection, and no index is kept. A row names the task and the adapter (by its id), the task's state before and after, the
 * claim the result answers (when it was handed out and how many times it had been handed out again), and the range of
 * txn ids [pos_before, pos_after) the result logged: empty when it changed nothing (a merge that found nothing new, or a
 * result of state and details only). The row also keeps the reason: the details the result gave, whole (any JSON value,
 * at most LG_TASK_DETAILS_MAX bytes), because the task's own details are overwritten by the next result and go with the
 * task. They are kept in the detail table (core/detail.h) and the row holds their id, as the task does, so a value the
 * task and its row share, or that many results repeat, is stored once. Deleting a task leaves its rows.
 *
 * A result that answers a claim (the task's header names the claim row of its attempt, and that row still describes the
 * task: same task, adapter and claim time) names that row in place of those, and keeps its stamp as an offset from the
 * claim time: most rows are then a dozen bytes or so. The retries come from the claim too, unless an update changed them
 * since, and then the row keeps its own. Any other result (a task never claimed, or finished by the manager after a
 * restore that lost the claim) keeps them all itself.
 */
typedef struct {
	uint64_t pos_before, pos_after;
	int64_t stamp;   /* when the result was written */
	int64_t claimed; /* when the task was handed out for this attempt (0: never) */
	uint32_t retries, adapter; /* the adapter's id (see adapter ids) */
	uint8_t from, to;
	uint8_t own_retries; /* with a claim: the row keeps retries (they differ from the claim's) */
	uint64_t detail;   /* the details the result gave: their id in the detail table (core/detail.h), 0 for none */
	uint64_t claim;    /* the claim row the result answers, 0 for none */
	uint32_t instance; /* the instance that claim gave (its names id; 0: none, or no claim) */
	char task[LG_TASK_ID_LEN + 1];
} report_hdr_t; /* in memory only: a row is stored as varints (report_store, report_decode) */

typedef struct {
	int64_t claimed;
	uint32_t timeout_ms, retries, adapter, instance;
	char task[LG_TASK_ID_LEN + 1];
} claim_hdr_t; /* in memory only: a row is stored as varints (claim_store, claim_decode) */

static lg_err_t claim_row(lg_graph_txn_t txn, uint64_t seq, claim_hdr_t *h);

// whether the job keeps audit and claim rows: 0 for a job made with config.audit false (LG_JOB_NO_AUDIT), and when the
// flags cannot be read (the txn then holds the failure)
static int audited(lg_graph_txn_t txn){
	unsigned f = 0;
	lg_err_t r = lg_graph_job_flags(txn, &f);
	if(r){
		tfail(txn, r);
		return 0;
	}
	return !(f & LG_JOB_NO_AUDIT);
}

// a row key: the sequence, a varint
static size_t seq_key(uint8_t k[VINT_MAX], uint64_t seq){ return vint_put(k, seq); }

static int seq_get(const void *key, size_t kn, uint64_t *seq){
	const uint8_t *p = key;
	return vint_get(&p, p + kn, seq) && p == (const uint8_t *)key + kn;
}

// the next sequence of a table keyed by one (ascending from 1)
static lg_err_t next_seq(lg_graph_txn_t txn, int tbl, uint64_t *seq){
	struct cursor_t c;
	lg_err_t r = lg_err_from_raw(txn_cursor_init(&c, (txn_t)txn, tbl));
	if(r)
		return tfail(txn, r);
	buffer_t k, d;
	r = lg_err_from_raw(cursor_get(&c, &k, &d, DB_LAST));
	*seq = 1;
	uint64_t lastseq = 0;
	int bad = r == LG_OK && !seq_get(k.data, k.size, &lastseq);
	if(r == LG_OK && !bad)
		*seq = lastseq + 1;
	cursor_close(&c);
	if(bad)
		return tfail(txn, LG_E_CORRUPT);
	return r == LG_OK || r == LG_E_NOT_FOUND ? LG_OK : tfail(txn, r);
}

// a signed difference as a varint's unsigned number: 0, -1, 1, -2, ... as 0, 1, 2, 3, ...
static uint64_t zz_put(int64_t a, int64_t b){
	const uint64_t d = (uint64_t)a - (uint64_t)b;
	return (d << 1) ^ (0 - (d >> 63));
}

static int64_t zz_get(uint64_t z, int64_t b){ return (int64_t)((uint64_t)b + ((z >> 1) ^ (0 - (z & 1)))); }

// whether claim row c is the one that handed out the attempt h is about; the row keeps its retries when they differ
static int claim_fits(const claim_hdr_t *c, report_hdr_t *h){
	if(c->claimed != h->claimed || c->adapter != h->adapter || memcmp(c->task, h->task, LG_TASK_ID_LEN))
		return 0;
	h->own_retries = c->retries != h->retries;
	return 1;
}

#define OWN_RETRIES (NSTATES * NSTATES) /* added to a row's states: retries follow the stamp */

// stores the row `seq`, the next one: h (whose detail is set here; adapter, and claim when it answers one, already are), with
// the details (a jsb value of dn bytes, or none) put in the detail table
static lg_err_t report_store(lg_graph_txn_t txn, uint64_t seq, report_hdr_t *h, const uint8_t *details, size_t dn){
	h->detail = 0;
	if(dn){
		lg_err_t r = lg_detail_store(txn, details, dn, &h->detail);
		if(r)
			return r;
	}
	// pos_before, pos_after - pos_before, from * NSTATES + to (+ OWN_RETRIES), detail, claim, then with a claim the stamp's
	// offset from the claim time (signed) and, with OWN_RETRIES, retries; else stamp, claimed, retries, adapter and the task
	// (16 bytes); varints, the times as unsigned
	uint8_t key[VINT_MAX], buf[9 * VINT_MAX + TASK_KEY_LEN];
	const int own = h->claim && h->own_retries;
	size_t n = vint_put(buf, h->pos_before);
	n += vint_put(buf + n, h->pos_after - h->pos_before);
	n += vint_put(buf + n, (uint64_t)h->from * NSTATES + h->to + (own ? OWN_RETRIES : 0));
	n += vint_put(buf + n, h->detail);
	n += vint_put(buf + n, h->claim);
	if(h->claim){
		n += vint_put(buf + n, zz_put(h->stamp, h->claimed));
		if(own)
			n += vint_put(buf + n, h->retries);
	}else{
		n += vint_put(buf + n, (uint64_t)h->stamp);
		n += vint_put(buf + n, (uint64_t)h->claimed);
		n += vint_put(buf + n, h->retries);
		n += vint_put(buf + n, h->adapter);
		if(!task_key(h->task, buf + n))
			return LG_E_BAD_ARG;
		n += TASK_KEY_LEN;
	}
	return tappend(txn, LG_GRAPH_TBL_REPORT, key, seq_key(key, seq), buf, n) ? LG_OK : sterr(txn, LG_E_INTERNAL);
}

// the row keeps `details` (the task's, a jsb document of dn bytes, or NULL) whole
lg_err_t report_put(lg_graph_txn_t txn, const char *tid, const task_t *t, unsigned from, uint64_t before, uint64_t after, int64_t now,
                           const uint8_t *details, size_t dn){
	if(!audited(txn))
		return lg_graph_txn_error(txn);
	report_hdr_t h = { .pos_before = before, .pos_after = after, .claimed = t->h.claimed, .retries = t->h.retries,
	                   .from = (uint8_t)from, .to = t->h.state };
	h.stamp = after > before ? lg_graph_txn_stamp(txn, before) : now;
	memcpy(h.task, tid, sizeof h.task);
	h.adapter = t->h.aid;
	lg_err_t r = LG_OK;
	if(t->h.claim){ // name the claim when it is still the attempt's (a restore may have kept the task but not its claims)
		claim_hdr_t c;
		r = claim_row(txn, t->h.claim, &c);
		if(!r && claim_fits(&c, &h))
			h.claim = t->h.claim;
		if(r == LG_E_NOT_FOUND)
			r = LG_OK;
	}
	uint64_t seq;
	if(!r)
		r = next_seq(txn, LG_GRAPH_TBL_REPORT, &seq);
	return r ? r : report_store(txn, seq, &h, details, details ? dn - 1 : 0); // the value, without its document end
}

/* A row as stored: a row that names a claim has its positions, states, details and claim, the stamp's offset in `stamp`
 * and maybe its own retries (report_resolve fills in the rest). Enough for the bisections on position. */
static lg_err_t report_decode(const void *key, size_t kn, const void *data, size_t dn, uint64_t *seq, report_hdr_t *h){
	*h = (report_hdr_t){ 0 };
	const uint8_t *p = data, *end = p + dn;
	uint64_t span, states, st, cl;
	if(!seq_get(key, kn, seq) || !vint_get(&p, end, &h->pos_before) || !vint_get(&p, end, &span) || span > UINT64_MAX - h->pos_before ||
	   !vint_get(&p, end, &states) || states >= 2 * OWN_RETRIES || !vint_get(&p, end, &h->detail) || !vint_get(&p, end, &h->claim) ||
	   !vint_get(&p, end, &st))
		return LG_E_CORRUPT;
	h->own_retries = states >= OWN_RETRIES;
	states %= OWN_RETRIES;
	h->pos_after = h->pos_before + span;
	h->from = (uint8_t)(states / NSTATES);
	h->to = (uint8_t)(states % NSTATES);
	h->stamp = (int64_t)st;
	if(h->claim){
		if(h->own_retries && !vint_get32(&p, end, &h->retries))
			return LG_E_CORRUPT;
		return p == end ? LG_OK : LG_E_CORRUPT;
	}
	if(h->own_retries) // only a row with a claim keeps them that way
		return LG_E_CORRUPT;
	if(!vint_get(&p, end, &cl) || !vint_get32(&p, end, &h->retries) || !vint_get32(&p, end, &h->adapter) || end - p != TASK_KEY_LEN)
		return LG_E_CORRUPT;
	h->claimed = (int64_t)cl;
	lg_job_id_unpack(p, h->task);
	return LG_OK;
}

// fills in what a decoded row takes from the claim it names
static lg_err_t report_resolve(lg_graph_txn_t txn, report_hdr_t *h){
	if(!h->claim)
		return LG_OK;
	claim_hdr_t c;
	lg_err_t r = claim_row(txn, h->claim, &c);
	if(r)
		return r == LG_E_NOT_FOUND ? tfail(txn, LG_E_CORRUPT) : r;
	h->claimed = c.claimed;
	h->stamp = zz_get((uint64_t)h->stamp, c.claimed);
	if(!h->own_retries)
		h->retries = c.retries;
	h->adapter = c.adapter;
	h->instance = c.instance;
	memcpy(h->task, c.task, sizeof h->task);
	return LG_OK;
}

// a row whole: report_decode, then report_resolve
static lg_err_t report_get(lg_graph_txn_t txn, const void *key, size_t kn, const void *data, size_t dn, uint64_t *seq, report_hdr_t *h){
	lg_err_t r = report_decode(key, kn, data, dn, seq, h);
	return r ? tfail(txn, r) : report_resolve(txn, h);
}

// the row numbered seq, which must be there
static lg_err_t report_row(lg_graph_txn_t txn, uint64_t seq, report_hdr_t *h){
	uint8_t k[VINT_MAX];
	const size_t kn = seq_key(k, seq);
	size_t dn;
	const void *d = tget(txn, LG_GRAPH_TBL_REPORT, k, kn, &dn);
	uint64_t got;
	if(!d)
		return tfail(txn, lg_graph_txn_error(txn) ? lg_graph_txn_error(txn) : LG_E_CORRUPT);
	return report_get(txn, k, kn, d, dn, &got, h);
}

// the "details" member of a row that has them (detail: their id, 0 for none)
static lg_err_t w_details(lg_graph_txn_t txn, lg_jbuf_t *out, uint64_t detail){
	if(!detail)
		return LG_OK;
	uint8_t *v;
	size_t vn;
	lg_err_t r = lg_detail_load(txn, detail, 0, &v, &vn);
	if(r)
		return r;
	lg_w_key(out, "details");
	lg_jbuf_add(out, v, vn);
	free(v);
	return LG_OK;
}

lg_err_t lg_report_dump(lg_graph_txn_t txn, uint64_t after, size_t limit, lg_jbuf_t *out, size_t *count, uint64_t *last, int *more){
	*count = 0;
	*more = 0;
	tbl_iter_t it;
	lg_err_t r = tbl_iter_open(txn, &it, LG_GRAPH_TBL_REPORT, NULL, 0);
	if(r)
		return r;
	if(after){
		uint8_t ak[VINT_MAX];
		tbl_iter_seek(&it, ak, seq_key(ak, after));
	}
	void *key, *data;
	size_t kn, dn;
	while(!r && tbl_iter_next(&it, &key, &kn, &data, &dn)){
		uint64_t seq;
		report_hdr_t h;
		if((r = report_get(txn, key, kn, data, dn, &seq, &h)))
			break;
		if(seq == after)
			continue;
		if(*count == limit){
			*more = 1;
			break;
		}
		size_t an;
		const char *adapter = adapter_name(txn, h.adapter, &an);
		if(!adapter){
			r = lg_graph_txn_error(txn);
			break;
		}
		*last = seq;
		lg_jbuf_byte(out, JSB_ARR);
		lg_w_str(out, "r", 1);
		lg_jbuf_byte(out, JSB_OBJ);
		lg_w_key(out, "seq");
		lg_w_u64(out, seq);
		lg_w_key(out, "task");
		lg_w_str(out, h.task, LG_TASK_ID_LEN);
		lg_w_key(out, "adapter");
		lg_w_str(out, adapter, an);
		lg_w_key(out, "from");
		lg_w_str(out, STATE_NAME[h.from], strlen(STATE_NAME[h.from]));
		lg_w_key(out, "state");
		lg_w_str(out, STATE_NAME[h.to], strlen(STATE_NAME[h.to]));
		lg_w_key(out, "retries");
		lg_w_u64(out, h.retries);
		lg_w_key(out, "pos_before");
		lg_w_u64(out, h.pos_before);
		lg_w_key(out, "pos_after");
		lg_w_u64(out, h.pos_after);
		lg_w_key(out, "stamp");
		lg_w_i64(out, h.stamp);
		lg_w_key(out, "claimed");
		lg_w_i64(out, h.claimed);
		if(h.claim){
			lg_w_key(out, "claim");
			lg_w_u64(out, h.claim);
		}
		if((r = w_details(txn, out, h.detail)))
			break;
		lg_jbuf_byte(out, JSB_OBJ_END);
		lg_jbuf_byte(out, JSB_ARR_END);
		(*count)++;
	}
	tbl_iter_close(&it);
	return r ? r : lg_graph_txn_error(txn) ? lg_graph_txn_error(txn) : out->err ? LG_E_NOMEM : LG_OK;
}

lg_err_t lg_report_restore(lg_graph_txn_t txn, const uint8_t *obj, size_t on){
	if(on < 2 || obj[0] != JSB_OBJ || !audited(txn)) // a job without audit has no rows to restore
		return lg_graph_txn_error(txn) ? lg_graph_txn_error(txn) : LG_E_BAD_ARG;
	report_hdr_t h = { 0 };
	char *tid = NULL, *adapter = NULL, *from = NULL, *state = NULL;
	const uint8_t *details = NULL; // the value, in the document
	size_t dl = 0;
	uint64_t seq = 0, x = 0;
	lg_err_t err = LG_OK;
	int seen = 0, m;
	lg_jw_t w = { obj + 1, obj + on, NULL };
	const uint8_t *key, *v;
	size_t kn, vn;
	while(!err && (m = lg_jw_member(&w, &key, &kn, &v, &vn)) > 0){
		if(KEY_IS(key, kn, "seq") && !(seen & 1)){
			err = num_u64(v, vn, &seq, UINT64_MAX);
			seen |= 1;
		}else if(KEY_IS(key, kn, "task") && !(seen & 2)){
			err = str_copy(v, vn, &tid);
			seen |= 2;
		}else if(KEY_IS(key, kn, "adapter") && !(seen & 4)){
			err = str_copy(v, vn, &adapter);
			seen |= 4;
		}else if(KEY_IS(key, kn, "from") && !(seen & 8)){
			err = str_copy(v, vn, &from);
			seen |= 8;
		}else if(KEY_IS(key, kn, "state") && !(seen & 16)){
			err = str_copy(v, vn, &state);
			seen |= 16;
		}else if(KEY_IS(key, kn, "retries") && !(seen & 32)){
			err = num_u64(v, vn, &x, UINT32_MAX);
			h.retries = (uint32_t)x;
			seen |= 32;
		}else if(KEY_IS(key, kn, "pos_before") && !(seen & 64)){
			err = num_u64(v, vn, &h.pos_before, UINT64_MAX >> 1);
			seen |= 64;
		}else if(KEY_IS(key, kn, "pos_after") && !(seen & 128)){
			err = num_u64(v, vn, &h.pos_after, UINT64_MAX >> 1);
			seen |= 128;
		}else if(KEY_IS(key, kn, "stamp") && !(seen & 256)){
			err = num_i64(v, vn, &h.stamp);
			seen |= 256;
		}else if(KEY_IS(key, kn, "claimed") && !(seen & 512)){
			err = num_i64(v, vn, &h.claimed);
			seen |= 512;
		}else if(KEY_IS(key, kn, "details") && !(seen & 1024)){
			if(v[0] != JSB_NULL){ // any JSON value; null: none, as when it is left out
				details = v;
				dl = vn;
			}
			seen |= 1024;
		}else if(KEY_IS(key, kn, "claim") && !(seen & 2048)){
			err = num_u64(v, vn, &h.claim, UINT64_MAX >> 1);
			seen |= 2048;
		}else{
			err = LG_E_BAD_ARG;
		}
	}
	uint64_t next = 0;
	if(!err && (m < 0 || (seen & 1023) != 1023 || !seq || !lg_job_id_valid(tid) || !*adapter || strlen(adapter) > NAME_MAX_LEN))
		err = LG_E_BAD_ARG;
	unsigned sf, st;
	if(!err && !(err = state_by_text(from, strlen(from), &sf)) && !(err = state_by_text(state, strlen(state), &st))){
		h.from = (uint8_t)sf;
		h.to = (uint8_t)st;
	}
	if(!err && (h.pos_before > h.pos_after || h.pos_after > (uint64_t)lg_graph_txn_count(txn) + 1))
		err = LG_E_BAD_ARG;
	if(!err && dl > LG_TASK_DETAILS_MAX)
		err = LG_E_BAD_ARG;
	if(!err && !(err = next_seq(txn, LG_GRAPH_TBL_REPORT, &next)) && seq != next)
		err = LG_E_BAD_ARG; // out of order, or a gap: a lookup by txn finds a row by its number
	if(!err && next > 1){ // the positions never fall as seq rises: a lookup by txn bisects on them
		report_hdr_t prev;
		if(!(err = report_row(txn, next - 1, &prev)) && (h.pos_before < prev.pos_before || h.pos_after < prev.pos_after))
			err = LG_E_BAD_ARG;
	}
	if(!err){
		memcpy(h.task, tid, sizeof h.task);
		err = adapter_make(txn, adapter, strlen(adapter), &h.adapter);
	}
	if(!err && h.claim){ // the claim it names, restored before it, must have handed out the attempt the row describes
		claim_hdr_t c;
		err = claim_row(txn, h.claim, &c);
		if(err == LG_E_NOT_FOUND || (!err && !claim_fits(&c, &h)))
			err = LG_E_BAD_ARG;
	}
	if(!err)
		err = report_store(txn, seq, &h, details, dl);
	free(tid);
	free(adapter);
	free(from);
	free(state);
	return err ? err : lg_graph_txn_error(txn);
}

/* The first row whose pos_after is above x: pos_after never falls as seq rises (the rows are written in txn order under the
 * job's one writer), so a bisection finds it. *seq is the sequence after the last row when there is none. */
static lg_err_t report_first_past(lg_graph_txn_t txn, uint64_t x, uint64_t *seq){
	uint64_t lo = 1, hi;
	lg_err_t r = next_seq(txn, LG_GRAPH_TBL_REPORT, &hi);
	if(r)
		return r;
	tbl_iter_t it;
	if((r = tbl_iter_open(txn, &it, LG_GRAPH_TBL_REPORT, NULL, 0)))
		return r;
	while(!r && lo < hi){
		uint64_t mid = lo + (hi - lo) / 2, got;
		uint8_t k[VINT_MAX];
		tbl_iter_seek(&it, k, seq_key(k, mid));
		void *key, *data;
		size_t kn, dn;
		report_hdr_t h;
		if(!tbl_iter_next(&it, &key, &kn, &data, &dn)){
			hi = mid;
		}else if(!(r = report_decode(key, kn, data, dn, &got, &h))){
			if(h.pos_after > x)
				hi = mid;
			else
				lo = mid + 1;
		}
	}
	tbl_iter_close(&it);
	*seq = lo;
	return r ? r : lg_graph_txn_error(txn);
}

static int report_match(const lg_report_sel_t *s, const report_hdr_t *h, const char *adapter, size_t an){
	if(!s)
		return 1;
	if(s->state_mask && !(s->state_mask & (1u << h->to)))
		return 0;
	if(s->adapters && !in_list(s->adapters, adapter, an))
		return 0;
	if(s->tasks && !in_list(s->tasks, h->task, LG_TASK_ID_LEN))
		return 0;
	if(s->since_us && h->stamp < s->since_us)
		return 0;
	if(s->until_us && h->stamp >= s->until_us)
		return 0;
	return 1;
}

// one report row as an object; instance (NULL: none) is the one the claim it answers gave
static lg_err_t report_write(lg_graph_txn_t txn, lg_jbuf_t *out, uint64_t seq, const report_hdr_t *h, const char *adapter, size_t an, const char *instance, size_t in){
	lg_jbuf_byte(out, JSB_OBJ);
	lg_w_key(out, "seq");
	lg_w_u64(out, seq);
	lg_w_key(out, "task");
	lg_w_str(out, h->task, LG_TASK_ID_LEN);
	lg_w_key(out, "adapter");
	lg_w_str(out, adapter, an);
	if(instance){
		lg_w_key(out, "instance");
		lg_w_str(out, instance, in);
	}
	lg_w_key(out, "from");
	lg_w_str(out, STATE_NAME[h->from], strlen(STATE_NAME[h->from]));
	lg_w_key(out, "state");
	lg_w_str(out, STATE_NAME[h->to], strlen(STATE_NAME[h->to]));
	lg_w_key(out, "retries");
	lg_w_u64(out, h->retries);
	lg_w_key(out, "timestamp");
	lg_w_f64(out, (double)h->stamp / 1e6);
	if(h->claimed){
		lg_w_key(out, "claimed");
		lg_w_f64(out, (double)h->claimed / 1e6);
	}
	lg_w_key(out, "pos_before");
	lg_w_u64(out, h->pos_before);
	lg_w_key(out, "pos_after");
	lg_w_u64(out, h->pos_after);
	lg_err_t r = w_details(txn, out, h->detail);
	lg_jbuf_byte(out, JSB_OBJ_END);
	return r;
}

lg_err_t lg_report_list(lg_graph_txn_t txn, uint64_t after, size_t limit, const lg_report_sel_t *sel, lg_jbuf_t *out, size_t *count, int *more, uint64_t *last){
	*count = 0;
	*more = 0;
	*last = 0;
	if(after == UINT64_MAX) // nothing follows the last id there can be
		return LG_OK;
	uint64_t at = 0, txnid = sel ? sel->txn : 0;
	if(sel && sel->record){ // the txn that logged the record; a record never logged, or another txn than `txn`, selects nothing
		uint64_t t = lg_graph_log_txnid(txn, sel->record);
		if(!t || (txnid && txnid != t))
			return lg_graph_txn_error(txn);
		txnid = t;
	}
	lg_err_t r = txnid ? report_first_past(txn, txnid, &at) : LG_OK;
	if(r)
		return r;
	if(after + 1 > at)
		at = after + 1;
	if(!limit)
		limit = LG_REPORT_LIST_LIMIT;
	tbl_iter_t it;
	if((r = tbl_iter_open(txn, &it, LG_GRAPH_TBL_REPORT, NULL, 0)))
		return r;
	if(at > 1){
		uint8_t k[VINT_MAX];
		tbl_iter_seek(&it, k, seq_key(k, at));
	}
	void *key, *data;
	size_t kn, dn;
	while(!r && tbl_iter_next(&it, &key, &kn, &data, &dn)){
		uint64_t seq;
		report_hdr_t h;
		if((r = report_decode(key, kn, data, dn, &seq, &h))){
			r = tfail(txn, r);
			break;
		}
		if(txnid && h.pos_before > txnid) // pos_before never falls either: nothing later logged this txn
			break;
		if(txnid && !(h.pos_before <= txnid && txnid < h.pos_after))
			continue;
		if((r = report_resolve(txn, &h)))
			break;
		size_t an;
		const char *adapter = adapter_name(txn, h.adapter, &an);
		if(!adapter){
			r = lg_graph_txn_error(txn);
			break;
		}
		if(!report_match(sel, &h, adapter, an))
			continue;
		if(*count == limit){
			*more = 1;
			break;
		}
		size_t in = 0;
		const char *instance = NULL;
		if(h.instance && !(instance = lg_names_str(txn, LG_NAMES_INSTANCE, h.instance, &in))){
			r = lg_graph_txn_error(txn);
			break;
		}
		if((r = report_write(txn, out, seq, &h, adapter, an, instance, in)))
			break;
		(*count)++;
		*last = seq;
	}
	tbl_iter_close(&it);
	return r ? r : lg_graph_txn_error(txn) ? lg_graph_txn_error(txn) : out->err ? LG_E_NOMEM : LG_OK;
}

/* ---------------------------------------------------------------- claims */

/*
 * One row per claim that handed out a task (lg_task_claim), written in the transaction of the claim. Keyed by a job-wide
 * sequence like the reports, so a row is found by its place in the order the claims happened. A row names the task, the
 * adapter (by its id), the instance string the claim gave (by its id; 0 when it gave none), how many times the task had been
 * handed out again, when it was handed out and the timeout it was given (0 = none). Deleting a task leaves its rows.
 */
// claimed (as unsigned), timeout_ms, retries, adapter, instance, then the task (16 bytes)
static lg_err_t claim_store(lg_graph_txn_t txn, uint64_t seq, const claim_hdr_t *h){
	uint8_t key[VINT_MAX], buf[5 * VINT_MAX + TASK_KEY_LEN];
	size_t n = vint_put(buf, (uint64_t)h->claimed);
	n += vint_put(buf + n, h->timeout_ms);
	n += vint_put(buf + n, h->retries);
	n += vint_put(buf + n, h->adapter);
	n += vint_put(buf + n, h->instance);
	if(!task_key(h->task, buf + n))
		return LG_E_BAD_ARG;
	n += TASK_KEY_LEN;
	return tappend(txn, LG_GRAPH_TBL_CLAIM, key, seq_key(key, seq), buf, n) ? LG_OK : sterr(txn, LG_E_INTERNAL);
}

lg_err_t claim_put(lg_graph_txn_t txn, const char *tid, const task_t *t, const char *instance, uint64_t *seq){
	*seq = 0;
	if(!audited(txn))
		return lg_graph_txn_error(txn);
	claim_hdr_t h = { .claimed = t->h.claimed, .timeout_ms = t->h.timeout_ms, .retries = t->h.retries };
	memcpy(h.task, tid, sizeof h.task);
	h.adapter = t->h.aid;
	lg_err_t r = LG_OK;
	if(instance)
		r = lg_names_id(txn, LG_NAMES_INSTANCE, instance, strlen(instance), 1, &h.instance);
	if(!r)
		r = next_seq(txn, LG_GRAPH_TBL_CLAIM, seq);
	return r ? r : claim_store(txn, *seq, &h);
}

static lg_err_t claim_decode(const void *key, size_t kn, const void *data, size_t dn, uint64_t *seq, claim_hdr_t *h){
	*h = (claim_hdr_t){ 0 };
	const uint8_t *p = data, *end = p + dn;
	uint64_t cl;
	if(!seq_get(key, kn, seq) || !vint_get(&p, end, &cl) || !vint_get32(&p, end, &h->timeout_ms) || !vint_get32(&p, end, &h->retries) ||
	   !vint_get32(&p, end, &h->adapter) || !vint_get32(&p, end, &h->instance) || (size_t)(end - p) != TASK_KEY_LEN)
		return LG_E_CORRUPT;
	h->claimed = (int64_t)cl;
	lg_job_id_unpack(p, h->task);
	return LG_OK;
}

// the row numbered seq; LG_E_NOT_FOUND when there is none
static lg_err_t claim_row(lg_graph_txn_t txn, uint64_t seq, claim_hdr_t *h){
	uint8_t k[VINT_MAX];
	const size_t kn = seq_key(k, seq);
	size_t dn;
	const void *d = tget(txn, LG_GRAPH_TBL_CLAIM, k, kn, &dn);
	uint64_t got;
	if(!d)
		return lg_graph_txn_error(txn) ? lg_graph_txn_error(txn) : LG_E_NOT_FOUND;
	return claim_decode(k, kn, d, dn, &got, h) ? tfail(txn, LG_E_CORRUPT) : LG_OK;
}

// the name of a row's adapter and instance (instance NULL when it gave none), or the failure
static lg_err_t claim_names(lg_graph_txn_t txn, const claim_hdr_t *h, const char **adapter, size_t *an, const char **instance, size_t *in){
	*instance = NULL;
	*in = 0;
	if(!(*adapter = adapter_name(txn, h->adapter, an)))
		return lg_graph_txn_error(txn);
	if(h->instance && !(*instance = lg_names_str(txn, LG_NAMES_INSTANCE, h->instance, in)))
		return lg_graph_txn_error(txn);
	return LG_OK;
}

lg_err_t lg_claimlog_dump(lg_graph_txn_t txn, uint64_t after, size_t limit, lg_jbuf_t *out, size_t *count, uint64_t *last, int *more){
	*count = 0;
	*more = 0;
	tbl_iter_t it;
	lg_err_t r = tbl_iter_open(txn, &it, LG_GRAPH_TBL_CLAIM, NULL, 0);
	if(r)
		return r;
	if(after){
		uint8_t ak[VINT_MAX];
		tbl_iter_seek(&it, ak, seq_key(ak, after));
	}
	void *key, *data;
	size_t kn, dn;
	while(!r && tbl_iter_next(&it, &key, &kn, &data, &dn)){
		uint64_t seq;
		claim_hdr_t h;
		if((r = claim_decode(key, kn, data, dn, &seq, &h)))
			break;
		if(seq == after)
			continue;
		if(*count == limit){
			*more = 1;
			break;
		}
		const char *adapter, *instance;
		size_t an, in;
		if((r = claim_names(txn, &h, &adapter, &an, &instance, &in)))
			break;
		*last = seq;
		lg_jbuf_byte(out, JSB_ARR);
		lg_w_str(out, "c", 1);
		lg_jbuf_byte(out, JSB_OBJ);
		lg_w_key(out, "seq");
		lg_w_u64(out, seq);
		lg_w_key(out, "task");
		lg_w_str(out, h.task, LG_TASK_ID_LEN);
		lg_w_key(out, "adapter");
		lg_w_str(out, adapter, an);
		if(instance){
			lg_w_key(out, "instance");
			lg_w_str(out, instance, in);
		}
		lg_w_key(out, "retries");
		lg_w_u64(out, h.retries);
		lg_w_key(out, "timeout_ms");
		lg_w_u64(out, h.timeout_ms);
		lg_w_key(out, "claimed");
		lg_w_i64(out, h.claimed);
		lg_jbuf_byte(out, JSB_OBJ_END);
		lg_jbuf_byte(out, JSB_ARR_END);
		(*count)++;
	}
	tbl_iter_close(&it);
	return r ? r : lg_graph_txn_error(txn) ? lg_graph_txn_error(txn) : out->err ? LG_E_NOMEM : LG_OK;
}

lg_err_t lg_claimlog_restore(lg_graph_txn_t txn, const uint8_t *obj, size_t on){
	if(on < 2 || obj[0] != JSB_OBJ || !audited(txn)) // a job without audit has no rows to restore
		return lg_graph_txn_error(txn) ? lg_graph_txn_error(txn) : LG_E_BAD_ARG;
	claim_hdr_t h = { 0 };
	char *tid = NULL, *adapter = NULL, *instance = NULL;
	uint64_t seq = 0, x = 0;
	lg_err_t err = LG_OK;
	int seen = 0, m;
	lg_jw_t w = { obj + 1, obj + on, NULL };
	const uint8_t *key, *v;
	size_t kn, vn;
	while(!err && (m = lg_jw_member(&w, &key, &kn, &v, &vn)) > 0){
		if(KEY_IS(key, kn, "seq") && !(seen & 1)){
			err = num_u64(v, vn, &seq, UINT64_MAX);
			seen |= 1;
		}else if(KEY_IS(key, kn, "task") && !(seen & 2)){
			err = str_copy(v, vn, &tid);
			seen |= 2;
		}else if(KEY_IS(key, kn, "adapter") && !(seen & 4)){
			err = str_copy(v, vn, &adapter);
			seen |= 4;
		}else if(KEY_IS(key, kn, "retries") && !(seen & 8)){
			err = num_u64(v, vn, &x, UINT32_MAX);
			h.retries = (uint32_t)x;
			seen |= 8;
		}else if(KEY_IS(key, kn, "timeout_ms") && !(seen & 16)){
			err = num_u64(v, vn, &x, UINT32_MAX);
			h.timeout_ms = (uint32_t)x;
			seen |= 16;
		}else if(KEY_IS(key, kn, "claimed") && !(seen & 32)){
			err = num_i64(v, vn, &h.claimed);
			seen |= 32;
		}else if(KEY_IS(key, kn, "instance") && !(seen & 64)){
			err = str_copy(v, vn, &instance);
			seen |= 64;
		}else{
			err = LG_E_BAD_ARG;
		}
	}
	uint64_t next = 0;
	if(!err && (m < 0 || (seen & 63) != 63 || !seq || !lg_job_id_valid(tid) || !*adapter || strlen(adapter) > NAME_MAX_LEN ||
	            (instance && !lg_instance_valid(instance))))
		err = LG_E_BAD_ARG;
	if(!err && !(err = next_seq(txn, LG_GRAPH_TBL_CLAIM, &next)) && seq != next)
		err = LG_E_BAD_ARG; // out of order, or a gap
	if(!err){
		memcpy(h.task, tid, sizeof h.task);
		err = adapter_make(txn, adapter, strlen(adapter), &h.adapter);
	}
	if(!err && instance)
		err = lg_names_id(txn, LG_NAMES_INSTANCE, instance, strlen(instance), 1, &h.instance);
	if(!err)
		err = claim_store(txn, seq, &h);
	free(tid);
	free(adapter);
	free(instance);
	return err ? err : lg_graph_txn_error(txn);
}

lg_err_t lg_claimlog_list(lg_graph_txn_t txn, uint64_t after, size_t limit, const lg_claimlog_sel_t *sel, lg_jbuf_t *out, size_t *count, int *more, uint64_t *last){
	*count = 0;
	*more = 0;
	*last = 0;
	if(after == UINT64_MAX) // nothing follows the last id there can be
		return LG_OK;
	uint32_t want = 0; // the instance's id when the selection names one
	if(sel && sel->instance){
		lg_err_t r = lg_names_id(txn, LG_NAMES_INSTANCE, sel->instance, strlen(sel->instance), 0, &want);
		if(r == LG_E_NOT_FOUND || r == LG_E_BAD_ARG) // never given, or not a string a claim could have given
			return lg_graph_txn_error(txn);
		if(r)
			return r;
	}
	if(!limit)
		limit = LG_CLAIMLOG_LIST_LIMIT;
	tbl_iter_t it;
	lg_err_t r = tbl_iter_open(txn, &it, LG_GRAPH_TBL_CLAIM, NULL, 0);
	if(r)
		return r;
	if(after){
		uint8_t k[VINT_MAX];
		tbl_iter_seek(&it, k, seq_key(k, after + 1));
	}
	void *key, *data;
	size_t kn, dn;
	while(!r && tbl_iter_next(&it, &key, &kn, &data, &dn)){
		uint64_t seq;
		claim_hdr_t h;
		if((r = claim_decode(key, kn, data, dn, &seq, &h)))
			break;
		if(sel && ((sel->since_us && h.claimed < sel->since_us) || (sel->until_us && h.claimed >= sel->until_us) ||
		           (sel->instance && h.instance != want) || (sel->tasks && !in_list(sel->tasks, h.task, LG_TASK_ID_LEN))))
			continue;
		const char *adapter, *instance;
		size_t an, in;
		if((r = claim_names(txn, &h, &adapter, &an, &instance, &in)))
			break;
		if(sel && sel->adapters && !in_list(sel->adapters, adapter, an))
			continue;
		if(*count == limit){
			*more = 1;
			break;
		}
		lg_jbuf_byte(out, JSB_OBJ);
		lg_w_key(out, "seq");
		lg_w_u64(out, seq);
		lg_w_key(out, "task");
		lg_w_str(out, h.task, LG_TASK_ID_LEN);
		lg_w_key(out, "adapter");
		lg_w_str(out, adapter, an);
		if(instance){
			lg_w_key(out, "instance");
			lg_w_str(out, instance, in);
		}
		lg_w_key(out, "retries");
		lg_w_u64(out, h.retries);
		lg_w_key(out, "timestamp");
		lg_w_f64(out, (double)h.claimed / 1e6);
		lg_w_key(out, "timeout");
		lg_w_f64(out, (double)h.timeout_ms / 1e3);
		lg_jbuf_byte(out, JSB_OBJ_END);
		(*count)++;
		*last = seq;
	}
	tbl_iter_close(&it);
	return r ? r : lg_graph_txn_error(txn) ? lg_graph_txn_error(txn) : out->err ? LG_E_NOMEM : LG_OK;
}

/* ---------------------------------------------------------------- results of txns */

lg_err_t lg_report_of_txns(lg_graph_txn_t txn, const lg_txnid_t *txns, size_t n, lg_jbuf_t *out){
	tbl_iter_t it;
	lg_err_t r = tbl_iter_open(txn, &it, LG_GRAPH_TBL_REPORT, NULL, 0);
	if(r)
		return r;
	for(size_t i = 0; !r && i < n; i++){ // the row that logged each txn, with the instance of the claim it answers
		uint64_t seq;
		if((r = report_first_past(txn, txns[i], &seq)))
			break;
		uint8_t k[VINT_MAX];
		tbl_iter_seek(&it, k, seq_key(k, seq));
		void *key, *data;
		size_t kn, dn;
		uint64_t got;
		report_hdr_t h;
		if(!tbl_iter_next(&it, &key, &kn, &data, &dn)){
			lg_jbuf_byte(out, JSB_NULL);
			continue;
		}
		if((r = report_decode(key, kn, data, dn, &got, &h))){
			r = tfail(txn, r);
			break;
		}
		if(got != seq || !(h.pos_before <= txns[i] && txns[i] < h.pos_after)){
			lg_jbuf_byte(out, JSB_NULL);
			continue;
		}
		if((r = report_resolve(txn, &h)))
			break;
		size_t an, in = 0;
		const char *instance = NULL, *adapter = adapter_name(txn, h.adapter, &an);
		if(!adapter || (h.instance && !(instance = lg_names_str(txn, LG_NAMES_INSTANCE, h.instance, &in)))){
			r = lg_graph_txn_error(txn);
			break;
		}
		r = report_write(txn, out, got, &h, adapter, an, instance, in);
	}
	tbl_iter_close(&it);
	return r ? r : lg_graph_txn_error(txn) ? lg_graph_txn_error(txn) : out->err ? LG_E_NOMEM : LG_OK;
}
