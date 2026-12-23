#ifndef LG_DERIVE_H
#define LG_DERIVE_H

#include <stdint.h>

#include "lg.h"

/*
 * Write-time derived properties (a node's or edge's time of last change is not one: it is read from the txnlog,
 * lg_graph_entry_stamp), computed from the log entries (by log id) in [from, lg_graph_log_next_id) of a write txn:
 *   depth         on a node           -> neighbors across edges with cost >= 0 get min(their depth, this depth + cost)
 *   cost          on an edge (>= 0)   -> the endpoint with the larger depth is lowered to the other's depth + cost
 * Only strict improvements are written, so the pass terminates. Numbers that are not finite or are negative costs
 * are ignored. Entries the pass itself writes are processed too. Returns LG_OK or the error (also sticky on txn).
 */
lg_err_t lg_derive(lg_graph_txn_t txn, lg_logid_t from);

#endif
