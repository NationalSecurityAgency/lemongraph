#ifndef LG_DETAIL_H
#define LG_DETAIL_H

/* The details a task result gives as its reason (any JSON value, at most LG_TASK_DETAILS_MAX bytes as jsb), kept in the
 * job's detail table: each distinct value once, deflated when that makes it smaller, named by an id from 1. Audit rows and
 * tasks hold the id, so a value both carry, or that many results repeat (one error from many tasks), is stored once. The
 * table is append-only, like the audit trail it serves. */
#include <stddef.h>
#include <stdint.h>

#include "lg.h"

/* the id of the jsb value v (n bytes, no document end; 0 < n <= LG_TASK_DETAILS_MAX), storing it if it is new. A write
 * txn. LG_OK, LG_E_BAD_ARG, LG_E_NOMEM or the txn's failure */
lg_err_t lg_detail_store(lg_graph_txn_t txn, const uint8_t *v, size_t n, uint64_t *id);
/* the value of id, in a buffer of its own (*out, *n bytes; free it), with a JSB_DOC_END after it (counted in *n) when doc
 * is set. LG_OK, LG_E_NOMEM, LG_E_CORRUPT or the txn's failure */
lg_err_t lg_detail_load(lg_graph_txn_t txn, uint64_t id, int doc, uint8_t **out, size_t *n);

#endif
