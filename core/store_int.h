#ifndef LG_STORE_INT_H
#define LG_STORE_INT_H

/* Not installed: what store.c and req.c share. */

#include "flow_int.h"
#include "store.h"

/* The completions a write handle has made, per adapter (lg_task_update_tally, lg_task_post_tally, lg_store_finish, ...): on
 * commit they are counted in the index for the usage figures. Zeroed when the handle begins and again after AGAIN. */
lg_tally_t *lg_store_tally(lg_store_txn_t *tx);

// fn(txn, tally, ud) in the job's write txn, redone on a larger map when the file fills up (so fn starts over each time it
// runs); the tally collects the task completions the write makes. The write loop store.h shows, kept in one place.
lg_err_t lg_store_write(const lg_store_t *st, const char *id, lg_err_t (*fn)(lg_graph_txn_t, lg_tally_t *, void *), void *ud);

#endif
