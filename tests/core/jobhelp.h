/* Test-side job helpers: a new job with one initial txn, published; the next txn id of a job. */
#ifndef LG_TEST_JOBHELP_H
#define LG_TEST_JOBHELP_H

#include "check.h"
#include "job.h"
#include "opnhelp.h"

/* init, if given, runs in the one txn on the new job; a nonzero return discards the job and is returned. idout may be NULL. */
static inline lg_err_t t_job_create(lg_t *lg, const char *id, const lg_graph_opts_t *opts,
                               lg_err_t (*init)(lg_graph_txn_t, void *), void *ud, char *idout){
	lg_job_new_t *nj;
	lg_err_t r = lg_job_new(lg, id, opts, &nj);
	if(r)
		return r;
	lg_graph_txn_t txn = NULL;
	r = lg_graph_txn_begin(lg_job_graph(nj), NULL, 0, &txn);
	if(!r && init)
		r = init(txn, ud);
	if(!r)
		r = lg_graph_txn_error(txn);
	if(txn)
		r = r ? (lg_graph_txn_abort(txn), r) : lg_graph_txn_commit(txn);
	if(r){
		lg_job_discard(nj);
		return r;
	}
	return lg_job_publish(nj, idout);
}

/* the job's next txn id: the position a reader that has seen everything resumes from */
static inline uint64_t t_next_txn(lg_t *lg, const char *id){
	lg_graph_t g;
	CHECK(LG_OK == lg_job_open(lg, id, LG_RDONLY, NULL, NULL, &g));
	lg_graph_txn_t t = t_begin(g, NULL, LG_RDONLY);
	CHECK(t);
	uint64_t n = lg_graph_txn_next_id(t);
	lg_graph_txn_abort(t);
	lg_graph_close(g);
	return n;
}

#endif
