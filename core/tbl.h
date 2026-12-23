#ifndef LG_TBL_H
#define LG_TBL_H

/* Not installed: the job file's sub-databases that hold the flow, task, report, claim, change and name state, and reading and writing them
 * on the graph txn (a txn_t) for the files that keep state there (flow.c, task.c, task_ops.c, audit.c, change.c, names.c). A failure is
 * recorded on the txn (the first one sticks and the commit refuses), as the graph's own calls do. The indices continue the graph's
 * own tables (the table list in lg.c, which asserts that it has no gap). */

#include <stddef.h>

#include "db.h"
#include "lg.h"
#include "lg_error_int.h"

#define LG_GRAPH_TBL_FLOW  8
#define LG_GRAPH_TBL_TASK  9
#define LG_GRAPH_TBL_OPEN  10
#define LG_GRAPH_TBL_QUEUE 11
#define LG_GRAPH_TBL_REPORT 12
#define LG_GRAPH_TBL_NAMES 13
#define LG_GRAPH_TBL_NAMES_IDX 14
#define LG_GRAPH_TBL_CLAIM 15
#define LG_GRAPH_TBL_CHANGE 16
#define LG_GRAPH_TBL_DETAIL 21
#define LG_GRAPH_TBL_DETAIL_IDX 22

// the failure recorded on the txn, else dflt
static inline lg_err_t sterr(lg_graph_txn_t txn, lg_err_t dflt){
	lg_err_t e = lg_graph_txn_error(txn);
	return e ? e : dflt;
}

static inline lg_err_t tfail(lg_graph_txn_t txn, lg_err_t e){
	txn_t t = (txn_t)txn;
	if(!t->err)
		t->err = e;
	return e;
}

// the value (valid until the txn next changes), or NULL when the key is not there or the read failed
static inline void *tget(lg_graph_txn_t txn, int tbl, const void *key, size_t klen, size_t *dlen){
	buffer_t k = { klen, (void *)key }, d;
	lg_err_t r = lg_err_from_raw(db_get((txn_t)txn, tbl, &k, &d));
	if(r == LG_OK){
		*dlen = d.size;
		return d.data;
	}
	if(r != LG_E_NOT_FOUND)
		tfail(txn, r);
	return NULL;
}

// 1 when stored
static inline int tput(lg_graph_txn_t txn, int tbl, const void *key, size_t klen, const void *data, size_t dlen){
	buffer_t k = { klen, (void *)key }, d = { dlen, (void *)data };
	lg_err_t r = lg_err_from_raw(db_put((txn_t)txn, tbl, &k, &d, 0));
	if(r != LG_OK)
		tfail(txn, r);
	return r == LG_OK;
}

// 1 when stored; the key must sort after every key in the table (a rising sequence), which spares the search and fills each
// page rather than splitting it
static inline int tappend(lg_graph_txn_t txn, int tbl, const void *key, size_t klen, const void *data, size_t dlen){
	buffer_t k = { klen, (void *)key }, d = { dlen, (void *)data };
	lg_err_t r = lg_err_from_raw(db_put((txn_t)txn, tbl, &k, &d, DB_APPEND));
	if(r != LG_OK)
		tfail(txn, r);
	return r == LG_OK;
}

// 1 when there was such a key
static inline int tdel(lg_graph_txn_t txn, int tbl, const void *key, size_t klen){
	buffer_t k = { klen, (void *)key };
	lg_err_t r = lg_err_from_raw(db_del((txn_t)txn, tbl, &k, NULL));
	if(r != LG_OK && r != LG_E_NOT_FOUND)
		tfail(txn, r);
	return r == LG_OK;
}

// iterates the keys that start with pfx (all of them when n is 0). Nothing may change in the table while it is open.
typedef struct iter_t tbl_iter_t;

static inline lg_err_t tbl_iter_open(lg_graph_txn_t txn, tbl_iter_t *it, int tbl, const void *pfx, size_t n){
	lg_err_t r = lg_err_from_raw(txn_iter_init(it, (txn_t)txn, tbl, (void *)pfx, (unsigned)n));
	return r == LG_OK ? LG_OK : tfail(txn, r);
}

// 1 with the next entry; 0 at the end or on failure (recorded on the txn)
static inline int tbl_iter_next(tbl_iter_t *it, void **key, size_t *kn, void **data, size_t *dn){
	lg_err_t r = lg_err_from_raw(iter_next(it));
	if(r != LG_OK){
		if(r != LG_E_NOT_FOUND)
			tfail((lg_graph_txn_t)it->cursor.txn, r);
		return 0;
	}
	*key = it->key.data;
	*kn = it->key.size;
	*data = it->data.data;
	*dn = it->data.size;
	return 1;
}

static inline void tbl_iter_seek(tbl_iter_t *it, const void *key, size_t klen){ iter_seek(it, (void *)key, (unsigned)klen); }

static inline void tbl_iter_close(tbl_iter_t *it){ iter_close(it); }

#endif
