#ifndef LG_NAMES_H
#define LG_NAMES_H

/* Not installed: short strings a job keeps once and refers to by a small number (core/names.c). A string belongs to a kind and gets
 * the next id of its kind (from 1, ascending, never reused); rows elsewhere in the job file store the id. Both reads run on the
 * graph txn, lg_names_id with create also writes. A failure is recorded on the txn. */

#include <stddef.h>
#include <stdint.h>

#include "lg.h"

#define LG_NAMES_ADAPTER  1 /* an adapter's name */
#define LG_NAMES_INSTANCE 2 /* the string an adapter gives to say which of its processes claimed a task */
#define LG_NAMES_ACTOR    3 /* who a settings write said made it (change.c) */
#define LG_NAMES_ROLE     4 /* a role a settings write was made under (change.c) */

#define LG_NAMES_MAX 1024 /* the longest string, in bytes (an actor can be that long); keeps every key of both tables inside DB_KEY_MAX */

/* The id of `name` (n bytes, 1..LG_NAMES_MAX). Without `create` a string never given an id is LG_E_NOT_FOUND. */
lg_err_t lg_names_id(lg_graph_txn_t txn, unsigned kind, const char *name, size_t n, int create, uint32_t *id);

/* The string of an id, valid until the txn next changes, or NULL (LG_E_CORRUPT recorded on the txn) for an id never given out. */
const char *lg_names_str(lg_graph_txn_t txn, unsigned kind, uint32_t id, size_t *n);

#endif
