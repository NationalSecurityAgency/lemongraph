#include <stdlib.h>

#include "flow_int.h"
#include "index.h"
#include "job.h"
#include "lg_error_int.h"
#include "store.h"

/*
 * Waiting for a change, without a sleep (the caller owns that: see store.h). Two things are cheap enough to do often:
 * read the storage's change stamp (a memory read) and compare it with the last one seen. A different stamp, or enough
 * time since the last real look (a backstop for what a stamp cannot say: a task's timeout running out, a stamp that
 * stopped moving because its file was replaced), earns one real look. The stamp is taken before the look, so a commit that
 * lands in between shows on the next poll. A real look reads and never writes, or it would move the stamp it waits on.
 */

#define BACKSTOP_US 1000000

struct lg_wait {
	lg_store_t st;
	lg_graph_t g;               /* delta: the job, held open (never a txn) for as long as the wait lasts */
	lg_txnid_t first;           /* delta: the position asked for, at least 1 */
	lg_store_claim_t claim;     /* claim */
	lg_index_t *ix;             /* claim: where the stamp is; NULL when there is no usable index, and then only the backstop runs */
	uint64_t stamp;
	int64_t looked;             /* when the last real look happened (lg_mono) */
	int claiming, primed;
};

static lg_err_t wait_new(const lg_store_t *st, lg_wait_t **out){
	*out = calloc(1, sizeof **out);
	if(!*out)
		return LG_E_NOMEM;
	(*out)->st = *st;
	return LG_OK;
}

lg_err_t lg_wait_delta(const lg_store_t *st, const char *id, lg_txnid_t pos, lg_wait_t **out){
	lg_wait_t *w;
	lg_err_t r = wait_new(st, &w);
	if(r)
		return r;
	w->first = pos < 1 ? 1 : pos;
	char canon[LG_JOB_ID_MAX + 1];
	if(!(r = lg_job_id_normalize(id, canon)))
		r = lg_job_open(st->lg, canon, LG_RDONLY, st->opts, st->creds, &w->g);
	if(r){
		free(w);
		return r;
	}
	*out = w;
	return LG_OK;
}

lg_err_t lg_wait_claim(const lg_store_t *st, const lg_store_claim_t *c, lg_wait_t **out){
	if(!c->adapter){
		lg_set_error(st->lg, LG_E_BAD_ARG, "claim needs an adapter");
		return LG_E_BAD_ARG;
	}
	if(c->instance && !lg_instance_valid(c->instance)){
		lg_set_error(st->lg, LG_E_BAD_ARG, "bad instance: 1 to %d bytes of text without control characters", LG_INSTANCE_MAX);
		return LG_E_BAD_ARG;
	}
	lg_wait_t *w;
	lg_err_t r = wait_new(st, &w);
	if(r)
		return r;
	w->claim = *c;
	w->claim.recs = NULL;
	w->claiming = 1;
	w->ix = lg_index_get(st->lg, st->opts);
	*out = w;
	return LG_OK;
}

// the delta op has something to say: data past the position, or a position past the end (answered at once)
static int delta_ready(lg_wait_t *w){
	lg_graph_txn_t txn;
	if(lg_graph_txn_begin(w->g, NULL, LG_RDONLY, &txn))
		return 1;
	const lg_txnid_t end = lg_graph_txn_next_id(txn);
	lg_graph_txn_abort(txn);
	return end != w->first;
}

static int claim_ready(lg_wait_t *w){
	int ready = 0;
	if(lg_store_claimable(&w->st, &w->claim, &ready))
		return 1; // let the claim itself report what is wrong
	return ready;
}

// 0 and *stamp set, or nonzero when there is no stamp to read
static int stamp_of(lg_wait_t *w, uint64_t *stamp){
	if(w->claiming)
		return !w->ix || lg_index_stamp(w->ix, stamp);
	return lg_graph_stamp(w->g, stamp);
}

int lg_wait_poll(lg_wait_t *w){
	const int64_t now = lg_mono(w->st.lg);
	uint64_t stamp = 0;
	const int have = !stamp_of(w, &stamp);
	if(w->primed && !(have && stamp != w->stamp) && now - w->looked < BACKSTOP_US)
		return 0;
	w->primed = 1;
	w->looked = now;
	const int ready = w->claiming ? claim_ready(w) : delta_ready(w);
	if(w->claiming){ // the look may have reopened or found the index: the stamp then comes from that one
		lg_index_t *ix = lg_index_get(w->st.lg, w->st.opts);
		if(ix != w->ix || !have){
			w->ix = ix;
			stamp = 0;
			stamp_of(w, &stamp);
		}
	}
	w->stamp = stamp;
	return ready;
}

void lg_wait_close(lg_wait_t *w){
	if(!w)
		return;
	if(w->g)
		lg_graph_close(w->g);
	free(w);
}
