#ifndef LG_DELTA_H
#define LG_DELTA_H

#include <stddef.h>
#include <stdint.h>

#include "jwalk.h"
#include "lg.h"

#define LG_DELTA_NODE    1
#define LG_DELTA_EDGE    2
#define LG_DELTA_DELETED 4
#define LG_DELTA_WITH_META   1 /* lg_delta `with`: include the change to the job meta as the [0, {...}] item */
#define LG_DELTA_LIMIT   10000 /* default object budget */
#define LG_WRITES_LIMIT  1000  /* lg_writes: default record budget */

/*
 * Appends the change set from txn `pos` (0 or 1 = from the start) to jsb array items [flags, {...}] in `items`. With `stop`
 * (a txn id, inclusive; 0 = no bound) it goes only as far as that txn, so the reader ends up holding the graph as it was after
 * txn `stop`. Whole transactions are scanned until at least `limit` objects (0 = default) are collected or the txns end, so
 * every response is a consistent graph state. *next_pos is the first txn not yet delivered (send it back as pos), *more is 1 if
 * there are txns between it and the end (or `stop`). A pos at or past the end yields no items and *next_pos = lg_graph_txn_next_id.
 *
 * A `stop` before the reader's position (stop + 1 < pos) goes back: the txns pos - 1 down to stop + 1 are undone, newest first,
 * and *next_pos is the lowest of them that was read (it falls; *more is 1 while it is above stop + 1). The items are the nodes
 * and edges those txns touched, in their state as of *next_pos; those that did not exist then are flagged deleted, those a
 * deletion took away come back.
 *
 * Each touched node/edge appears once, in its state as of *next_pos: flags are 1 node, 2 edge, 4 deleted (OR-ed).
 * Nodes come before edges, and a new edge also lists its endpoints. Deleted objects carry just ID (nodes also
 * type and value); objects created and deleted inside the range are left out; deleting a node lists its cascaded
 * edges. With LG_DELTA_WITH_META in `with`, a change to the job meta comes first as [0, {"meta": {...}, "remove": [...]}]: the
 * lg_value_diff from the meta the reader holds (as of pos) to the meta as of *next_pos, forward or back, so a reader removes the
 * paths and merges the body; the body also carries the meta's new $updateID and $last_modified (lg_job_meta_view), and a first
 * read gets the whole meta. No new meta version, no item (with = 0 never emits it). The
 * config, which holds the access roles, is never in a delta: it is read on its own (lg_job_config_get). Node: {ID,type,value,<props>}; edge adds srcID
 * and tgtID.
 * Returns LG_OK or an error (sticky on txn for storage errors; LG_E_CORRUPT for a broken log).
 */
lg_err_t lg_delta(lg_graph_txn_t txn, lg_txnid_t pos, lg_txnid_t stop, size_t limit, unsigned with, lg_jbuf_t *items, lg_txnid_t *next_pos, int *more);

/*
 * Appends what the transactions [pos, to) wrote, one object per log entry in log order, to jsb `items` (pos 0 or 1 = from the
 * start; to 0 = the end). Whole transactions are read until at least `limit` records (0 = LG_WRITES_LIMIT) are collected or
 * the range ends. *next_pos is the first txn not yet read (send it back as pos), *more is 1 if the range goes on past it.
 * Unlike lg_delta this is the history, not the state: a value written and written again shows both, and a deletion is named
 * in the txn that made it. Every object has "$txn", "$op" ("add", "set" or "delete") and "$kind" ("node", "edge" or "prop"):
 *   add node/edge      "$ID", the key fields (an edge also "$srcID" and "$tgtID")
 *   set prop           "$ID" and "$on" (the node or edge that owns it), "$path" (its key, then nested keys), "$value" (the whole new value)
 *   delete node/edge   as add; deleting a node also lists the edges that went with it, each with "$cascade" (the node's "$ID")
 *   delete prop        as set prop, "$value" being what was deleted
 * Graph-level properties (meta and config, which hold the access roles) are not listed. Returns LG_OK or an error (sticky on
 * txn for storage errors; LG_E_CORRUPT for a broken log).
 */
lg_err_t lg_writes(lg_graph_txn_t txn, lg_txnid_t pos, lg_txnid_t to, size_t limit, lg_jbuf_t *items, lg_txnid_t *next_pos, int *more);

/* IDs of the nodes and edges touched by log entries in the log range [from, to) (log ids, not txn ids): created, property-changed or deleted
 * (a new edge also lists its endpoints). to == 0 or past the end of the log means the end of the log. Sorted, unique,
 * malloc'd (free both). */
lg_err_t lg_touched(lg_graph_txn_t txn, uint64_t from, uint64_t to, uint64_t **nodes, size_t *nn, uint64_t **edges, size_t *ne);
/* The same, counting a property change (a version or a deletion of one) only when its key is one of keys[0..nk) (string ids,
 * sorted ascending, no repeats): a change to any other property touches nothing, and its owner is not looked up. Records of
 * nodes and edges count as in lg_touched. keys NULL counts every property, as lg_touched does; nk 0 with keys set counts none. */
lg_err_t lg_touched_keys(lg_graph_txn_t txn, uint64_t from, uint64_t to, const lg_strid_t *keys, size_t nk, uint64_t **nodes, size_t *nn,
                         uint64_t **edges, size_t *ne);

/* Appends one node or edge to b as of txn asof (its properties and $last_modified then; 0 = the latest state), in the delta
 * shape ({ID,type,value,<props>}, edges add srcID/tgtID). LG_E_NOT_FOUND if id is neither. */
lg_err_t lg_render_object(lg_graph_txn_t txn, lg_logid_t id, lg_txnid_t asof, lg_jbuf_t *b);

#endif
