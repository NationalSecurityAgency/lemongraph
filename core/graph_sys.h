#ifndef LG_GRAPH_SYS_H
#define LG_GRAPH_SYS_H
/*
 * Internal only (core/, tests/core); not part of the public API. The job's middleware settings are graph-level
 * properties (pid 0) whose keys start with '$'. Client writes of '$' keys are refused (LG_E_RESERVED_KEY), so these
 * can only be written through lg_graph_sys_set and removed through lg_graph_sys_unset (the public unset calls refuse
 * '$' keys the way writes do). Reads use lg_graph_get like any other key.
 */
#include "change.h"
#include "lg.h"

#define LG_GRAPH_SYS_ROLES    "$roles"
#define LG_GRAPH_SYS_ENABLED  "$enabled"
#define LG_GRAPH_SYS_PRIORITY "$priority"
#define LG_GRAPH_SYS_PAUSED   "$paused"
#define LG_GRAPH_SYS_CONFIG   "$config"
#define LG_GRAPH_SYS_ADAPTERS "$adapters" // the flows' settings: written from the flow records (flow.c), never directly

/* Each key's bit, in the order above: a change row (change.h) says which of them a txn changed. */
#define LG_GRAPH_SYS_F_ROLES    1u
#define LG_GRAPH_SYS_F_ENABLED  2u
#define LG_GRAPH_SYS_F_PRIORITY 4u
#define LG_GRAPH_SYS_F_PAUSED   8u
#define LG_GRAPH_SYS_F_CONFIG   16u
#define LG_GRAPH_SYS_F_ADAPTERS 32u
#define LG_GRAPH_SYS_F_ALL      63u

int lg_graph_sys_key(const void *key, size_t klen); // 1 for one of the six keys above
unsigned lg_graph_sys_flag(const void *key, size_t klen); // its LG_GRAPH_SYS_F_* bit; 0 for any other key
lg_prop_t *lg_graph_sys_set(lg_graph_txn_t txn, const void *key, size_t klen, const void *val, size_t vlen); // other keys: NULL, last error LG_E_RESERVED_KEY
void lg_graph_sys_unset(lg_graph_txn_t txn, const void *key, size_t klen); // other keys: nothing is unset, last error LG_E_RESERVED_KEY
/* Any record of one of these keys on the job itself (a whole value, a splice or a deletion, whichever path writes it, a
 * restore's replay included) marks the key's bit on the txn; when the log segment closes (commit or split) the marked bits
 * become the segment's change row, with who lg_graph_txn_set_who gave (change.h; borrowed until commit). An equal value
 * logs nothing and marks nothing. */
void lg_graph_txn_set_who(lg_graph_txn_t txn, const lg_change_who_t *who);

/*
 * The properties lg derives on nodes and edges are '$' keys too; the graph API refuses client writes of them. They are
 * written only through lg_graph_sys_entity_set, which accepts exactly these two and refuses anything else
 * (LG_E_RESERVED_KEY). Ingest also lets a client supply $depth (nodes) and $cost (edges), validated there.
 */
#define LG_GRAPH_SYS_DEPTH "$depth"
#define LG_GRAPH_SYS_COST  "$cost"

int lg_graph_sys_entity_key(const void *key, size_t klen); // 1 for one of the two keys above
lg_prop_t *lg_graph_sys_entity_set(lg_graph_txn_t txn, lg_entry_t *owner, const void *key, size_t klen, const void *val, size_t vlen);
#endif
